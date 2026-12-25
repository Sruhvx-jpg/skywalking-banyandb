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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCloudOffloadProgress(t *testing.T) {
	t.Run("save_load_unmarshal_and_delete_roundtrip", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "nested", cloudOffloadProgressFile)

		got, err := loadCloudOffloadProgress(path)
		require.NoError(t, err)
		require.Nil(t, got)

		want := &cloudOffloadProgress{
			Group:   "sw_metric",
			Segment: "seg-20260601",
			ShardID: 2,
			NodeID:  "data-hot-1",
			Status:  "UPLOADING",
			Current: "parts/0001/primary.bin",
			UpNext:  "parts/0001/timestamps.bin",
			CompletedFiles: map[string]cloudUploadedFile{
				"parts/0001/meta.bin": {
					RemoteKey:      "measure/sw_metric/seg-20260601/shard-2/replicas/data-hot-1/parts/0001/meta.bin",
					ETag:           `"etag-1"`,
					ChecksumCRC32C: "abc==",
					Size:           512,
				},
			},
		}
		require.NoError(t, saveCloudOffloadProgress(path, want))

		loaded, err := loadCloudOffloadProgress(path)
		require.NoError(t, err)
		require.Equal(t, want, loaded)

		require.NoError(t, deleteCloudOffloadProgress(path))
		require.NoError(t, deleteCloudOffloadProgress(path)) // idempotent
		after, err := loadCloudOffloadProgress(path)
		require.NoError(t, err)
		require.Nil(t, after)
	})

	t.Run("unmarshal_null_completed_files_initializes_map", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), cloudOffloadProgressFile)
		require.NoError(t, os.WriteFile(path, []byte(`{"group":"g1","segment":"seg-1","status":"UPLOADING"}`), 0o600))

		loaded, err := loadCloudOffloadProgress(path)
		require.NoError(t, err)
		require.Equal(t, "g1", loaded.Group)
		require.NotNil(t, loaded.CompletedFiles)
		require.Empty(t, loaded.CompletedFiles)
	})

	t.Run("unmarshal_corrupt_json_errors", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), cloudOffloadProgressFile)
		require.NoError(t, os.WriteFile(path, []byte(`{bad-json`), 0o600))

		_, err := loadCloudOffloadProgress(path)
		require.ErrorContains(t, err, "parse cloud offload progress")
	})
}
