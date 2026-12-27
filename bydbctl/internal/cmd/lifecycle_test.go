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
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
)

func TestLifecycleResumeCmd(t *testing.T) {
	runCmd := func(args ...string) (string, error) {
		ResetFlags()
		root := &cobra.Command{Use: "bydbctl"}
		RootCmdFlags(root)
		SetTestArgs(args)
		t.Cleanup(ResetFlags)
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		root.SetArgs(args)
		err := root.Execute()
		return out.String(), err
	}

	writeCheckpoint := func(t *testing.T, dir, name string, doc map[string]any) string {
		t.Helper()
		raw, err := json.MarshalIndent(doc, "", "  ")
		require.NoError(t, err)
		p := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(p, raw, 0o600))
		return p
	}

	t.Run("auto_mode_resets_halted_and_retry_count_preserving_completed_files", func(t *testing.T) {
		dir := t.TempDir()
		cp0 := writeCheckpoint(t, dir, "sw_metric_20260601_shard-0_cloud_offload_progress.json", map[string]any{
			"group":       "sw_metric",
			"segment":     "seg-20260601",
			"shard_id":    0,
			"status":      "HALTED",
			"halted":      true,
			"retry_count": 4,
			"completed_files": map[string]any{
				"metadata": map[string]any{"remote_key": "k1", "size": 8, "checksum_crc32c": "abc=="},
			},
		})
		cp1 := writeCheckpoint(t, dir, "sw_metric_20260601_shard-1_cloud_offload_progress.json", map[string]any{
			"group":       "sw_metric",
			"segment":     "seg-20260601",
			"shard_id":    1,
			"status":      "HALTED",
			"halted":      true,
			"retry_count": 3,
		})
		other := writeCheckpoint(t, dir, "other_group_20260601_shard-0_cloud_offload_progress.json", map[string]any{
			"group":       "other_group",
			"segment":     "seg-20260601",
			"halted":      true,
			"retry_count": 4,
		})

		out, err := runCmd(
			"lifecycle", "resume",
			"--group=sw_metric",
			"--segment=seg-20260601",
			"--mode=auto",
			"--progress-dir="+dir,
		)
		require.NoError(t, err)

		var res lifecycleResumeResult
		require.NoError(t, json.Unmarshal([]byte(out), &res))
		require.Equal(t, "sw_metric", res.Group)
		require.Equal(t, "seg-20260601", res.Segment)
		require.Equal(t, "auto", res.Mode)
		require.Equal(t, "reset_for_auto_resume", res.Action)
		require.Len(t, res.Released, 2)

		for _, p := range []string{cp0, cp1} {
			raw, readErr := os.ReadFile(p)
			require.NoError(t, readErr)
			var updated map[string]any
			require.NoError(t, json.Unmarshal(raw, &updated))
			require.Equal(t, false, updated["halted"])
			require.Equal(t, float64(0), updated["retry_count"])
			require.Equal(t, "UPLOADING", updated["status"])
		}

		// Completed files preserved on cp0.
		raw0, err := os.ReadFile(cp0)
		require.NoError(t, err)
		var doc0 map[string]any
		require.NoError(t, json.Unmarshal(raw0, &doc0))
		require.Contains(t, doc0["completed_files"], "metadata")

		// Unrelated group checkpoint untouched.
		rawOther, err := os.ReadFile(other)
		require.NoError(t, err)
		var docOther map[string]any
		require.NoError(t, json.Unmarshal(rawOther, &docOther))
		require.Equal(t, true, docOther["halted"])
		require.Equal(t, float64(4), docOther["retry_count"])
	})

	t.Run("restart_mode_deletes_matching_checkpoints_and_accepts_bare_suffix", func(t *testing.T) {
		dir := t.TempDir()
		cp0 := writeCheckpoint(t, dir, "sw_metric_20260601_shard-0_cloud_offload_progress.json", map[string]any{
			"group":  "sw_metric",
			"halted": true,
		})
		other := writeCheckpoint(t, dir, "sw_metric_20260602_shard-0_cloud_offload_progress.json", map[string]any{
			"group":  "sw_metric",
			"halted": true,
		})

		out, err := runCmd(
			"lifecycle", "resume",
			"-g", "sw_metric",
			"--segment=20260601",
			"--mode=restart",
			"--progress-dir="+dir,
		)
		require.NoError(t, err)

		var res lifecycleResumeResult
		require.NoError(t, json.Unmarshal([]byte(out), &res))
		require.Equal(t, "seg-20260601", res.Segment)
		require.Equal(t, "deleted_for_restart", res.Action)
		require.Equal(t, []string{"sw_metric_20260601_shard-0_cloud_offload_progress.json"}, res.Released)

		_, statErr := os.Stat(cp0)
		require.True(t, os.IsNotExist(statErr))
		_, statErr = os.Stat(other)
		require.NoError(t, statErr)
	})

	t.Run("validation_errors", func(t *testing.T) {
		dir := t.TempDir()

		_, err := runCmd("lifecycle", "resume", "--segment=seg-20260601", "--progress-dir="+dir)
		require.ErrorContains(t, err, "--group is required")

		_, err = runCmd("lifecycle", "resume", "--group=sw_metric", "--progress-dir="+dir)
		require.ErrorContains(t, err, "--segment is required")

		_, err = runCmd("lifecycle", "resume", "--group=sw_metric", "--segment=seg-20260601", "--mode=halt-and-alert", "--progress-dir="+dir)
		require.ErrorContains(t, err, "invalid --mode")

		_, err = runCmd("lifecycle", "resume", "--group=../escape", "--segment=seg-20260601", "--progress-dir="+dir)
		require.ErrorContains(t, err, "invalid --group")

		_, err = runCmd("lifecycle", "resume", "--group=sw_metric", "--segment=seg-20260601", "--progress-dir="+dir)
		require.ErrorContains(t, err, "no cloud offload checkpoints found")
	})
}
