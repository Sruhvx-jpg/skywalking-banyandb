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

package lifecycle

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/apache/skywalking-banyandb/pkg/fs"
)

const cloudOffloadProgressFile = "cloud_offload_progress.json"

var errCorruptCloudProgress = errors.New("corrupt cloud offload progress")

type cloudUploadedFile struct {
	RemoteKey      string `json:"remote_key"`
	ETag           string `json:"etag,omitempty"`
	ChecksumCRC32C string `json:"checksum_crc32c"`
	Size           int64  `json:"size"`
}

type cloudOffloadProgress struct {
	UpdatedAt      time.Time                    `json:"updated_at,omitempty"`
	CompletedFiles map[string]cloudUploadedFile `json:"completed_files"`
	Catalog        string                       `json:"catalog,omitempty"`
	Group          string                       `json:"group"`
	Segment        string                       `json:"segment"`
	NodeID         string                       `json:"node_id"`
	ReplicaPrefix  string                       `json:"replica_prefix,omitempty"`
	Status         string                       `json:"status"`
	Current        string                       `json:"current,omitempty"`
	UpNext         string                       `json:"upnext,omitempty"`
	RetryCount     int                          `json:"retry_count,omitempty"`
	ShardID        uint32                       `json:"shard_id"`
	Halted         bool                         `json:"halted,omitempty"`
}

func saveCloudOffloadProgress(path string, p *cloudOffloadProgress) error {
	if p.CompletedFiles == nil {
		p.CompletedFiles = make(map[string]cloudUploadedFile)
	}
	data, err := json.MarshalIndent(p, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal cloud offload progress: %w", err)
	}
	data = append(data, '\n')
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return fmt.Errorf("create cloud offload progress dir: %w", err)
	}
	_, err = fs.NewLocalFileSystem().WriteAtomic(data, path, 0o600)
	return err
}

func loadCloudOffloadProgress(path string) (*cloudOffloadProgress, error) {
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var p cloudOffloadProgress
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("%w: parse cloud offload progress %q: %w", errCorruptCloudProgress, path, err)
	}
	if p.CompletedFiles == nil {
		p.CompletedFiles = make(map[string]cloudUploadedFile)
	}
	return &p, nil
}

func deleteCloudOffloadProgress(path string) error {
	err := os.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func cloudProgressFileName(group, segmentSuffix string, shardID uint32) string {
	return fmt.Sprintf("%s_%s_shard-%d_%s", group, segmentSuffix, shardID, cloudOffloadProgressFile)
}

func listCloudOffloadProgressFiles(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read cloud offload progress dir %q: %w", dir, err)
	}
	suffix := "_" + cloudOffloadProgressFile
	var paths []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == cloudOffloadProgressFile || strings.HasSuffix(name, suffix) {
			paths = append(paths, filepath.Join(dir, name))
		}
	}
	sort.Strings(paths)
	return paths, nil
}

func findCloudOffloadProgressFiles(dir, group, segment string) ([]string, error) {
	all, err := listCloudOffloadProgressFiles(dir)
	if err != nil {
		return nil, err
	}
	segSuffix := strings.TrimPrefix(segment, "seg-")
	prefix := fmt.Sprintf("%s_%s_shard-", group, segSuffix)
	fileSuffix := "_" + cloudOffloadProgressFile
	var matches []string
	for _, p := range all {
		base := filepath.Base(p)
		if strings.HasPrefix(base, prefix) && strings.HasSuffix(base, fileSuffix) {
			matches = append(matches, p)
		}
	}
	return matches, nil
}

func replicaLockFilePath(dir, group, segmentSuffix string, shardID uint32) string {
	return filepath.Join(dir, fmt.Sprintf("%s_%s_shard-%d.lock", group, segmentSuffix, shardID))
}

func acquireReplicaLock(lockPath string) (fs.File, error) {
	if err := os.MkdirAll(filepath.Dir(lockPath), 0o700); err != nil {
		return nil, fmt.Errorf("create replica lock dir: %w", err)
	}
	lockFile, err := fs.NewLocalFileSystem().CreateLockFile(lockPath, 0o600, fs.PreserveUntilLocked())
	if err != nil {
		return nil, fmt.Errorf("acquire exclusive replica lock %q: %w", lockPath, err)
	}
	return lockFile, nil
}
