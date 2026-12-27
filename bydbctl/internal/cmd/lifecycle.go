// Licensed to Apache Software Foundation (ASF) under one or more contributor
// license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright
// ownership. Apache Software Foundation (ASF) licenses this file to you under
// the Apache License, Version 2.0 (the "License"); you may
// not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package cmd

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/spf13/cobra"

	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/version"
)

const cloudProgressFileSuffix = "_cloud_offload_progress.json"

type lifecycleResumeResult struct {
	Group    string   `json:"group"`
	Segment  string   `json:"segment"`
	Mode     string   `json:"mode"`
	Action   string   `json:"action"`
	Released []string `json:"released"`
}

func isLifecycleCommand(c *cobra.Command) bool {
	for ; c != nil && c.HasParent(); c = c.Parent() {
		if c.Name() == "lifecycle" && !c.Parent().HasParent() {
			return true
		}
	}
	return false
}

func newLifecycleCmd() *cobra.Command {
	lifecycleCmd := &cobra.Command{
		Use:     "lifecycle",
		Version: version.Build(),
		Short:   "Manage cloud lifecycle offload recovery",
	}
	lifecycleCmd.AddCommand(newLifecycleResumeCmd())
	return lifecycleCmd
}

func newLifecycleResumeCmd() *cobra.Command {
	var (
		group       string
		segment     string
		mode        string
		progressDir string
	)
	resumeCmd := &cobra.Command{
		Use:     "resume",
		Version: version.Build(),
		Short:   "Release halted cloud offload checkpoints for a group segment",
		Args:    cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			res, err := resumeCloudOffloadCheckpoints(group, segment, mode, progressDir)
			if err != nil {
				return err
			}
			encoded, err := json.MarshalIndent(res, "", "  ")
			if err != nil {
				return fmt.Errorf("marshal lifecycle resume result: %w", err)
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "%s\n", encoded)
			return err
		},
	}
	resumeCmd.Flags().StringVarP(&group, "group", "g", "", "Group name of the halted cloud offload")
	resumeCmd.Flags().StringVar(&segment, "segment", "", "Segment name or suffix (e.g. seg-20260601 or 20260601)")
	resumeCmd.Flags().StringVar(&mode, "mode", "auto", "Recovery mode to release checkpoints into: auto|restart")
	resumeCmd.Flags().StringVar(&progressDir, "progress-dir", "/tmp", "Directory containing cloud offload progress checkpoints")
	return resumeCmd
}

func validateCheckpointToken(field, val string) error {
	if val == "" {
		return fmt.Errorf("--%s is required", field)
	}
	if strings.ContainsAny(val, `/\`) || strings.Contains(val, "..") {
		return fmt.Errorf("invalid --%s value %q", field, val)
	}
	return nil
}

func resumeCloudOffloadCheckpoints(group, segment, mode, progressDir string) (*lifecycleResumeResult, error) {
	group = strings.TrimSpace(group)
	if err := validateCheckpointToken("group", group); err != nil {
		return nil, err
	}
	segSuffix := strings.TrimPrefix(strings.TrimSpace(segment), "seg-")
	if err := validateCheckpointToken("segment", segSuffix); err != nil {
		return nil, err
	}
	if mode != "auto" && mode != "restart" {
		return nil, fmt.Errorf("invalid --mode %q: must be one of auto, restart", mode)
	}
	progressDir = strings.TrimSpace(progressDir)
	if progressDir == "" {
		return nil, fmt.Errorf("--progress-dir is required")
	}

	paths, err := matchCloudProgressFiles(progressDir, group, segSuffix)
	if err != nil {
		return nil, err
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no cloud offload checkpoints found for group %q segment %q in %q", group, "seg-"+segSuffix, progressDir)
	}

	action := "reset_for_auto_resume"
	if mode == "restart" {
		action = "deleted_for_restart"
	}

	released := make([]string, 0, len(paths))
	for _, p := range paths {
		if mode == "restart" {
			if rmErr := os.Remove(p); rmErr != nil {
				return nil, fmt.Errorf("delete checkpoint %q: %w", p, rmErr)
			}
			released = append(released, filepath.Base(p))
			continue
		}
		if resetErr := resetCheckpointForAuto(p); resetErr != nil {
			return nil, resetErr
		}
		released = append(released, filepath.Base(p))
	}

	return &lifecycleResumeResult{
		Group:    group,
		Segment:  "seg-" + segSuffix,
		Mode:     mode,
		Action:   action,
		Released: released,
	}, nil
}

func matchCloudProgressFiles(dir, group, segSuffix string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read progress directory %q: %w", dir, err)
	}
	prefix := fmt.Sprintf("%s_%s_shard-", group, segSuffix)
	var matches []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if strings.HasPrefix(name, prefix) && strings.HasSuffix(name, cloudProgressFileSuffix) {
			matches = append(matches, filepath.Join(dir, name))
		}
	}
	sort.Strings(matches)
	return matches, nil
}

func resetCheckpointForAuto(path string) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("read checkpoint %q: %w", path, err)
	}
	var doc map[string]any
	if err = json.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("parse checkpoint %q: %w", path, err)
	}
	doc["halted"] = false
	doc["retry_count"] = 0
	doc["status"] = "UPLOADING"
	doc["updated_at"] = time.Now().UTC().Format(time.RFC3339Nano)

	data, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal checkpoint %q: %w", path, err)
	}
	data = append(data, '\n')
	if _, err = fs.NewLocalFileSystem().WriteAtomic(data, path, 0o600); err != nil {
		return fmt.Errorf("write checkpoint %q: %w", path, err)
	}
	return nil
}
