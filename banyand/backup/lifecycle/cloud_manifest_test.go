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
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

type memCloudFS struct {
	uploadErr error
	objects   map[string][]byte
	mu        sync.Mutex
}

func newMemCloudFS() *memCloudFS {
	return &memCloudFS{objects: make(map[string][]byte)}
}

func (m *memCloudFS) Upload(_ context.Context, p string, data io.Reader) error {
	if m.uploadErr != nil {
		return m.uploadErr
	}
	raw, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.objects[p] = raw
	m.mu.Unlock()
	return nil
}

func (m *memCloudFS) UploadIfNotExists(_ context.Context, p string, data io.Reader) error {
	if m.uploadErr != nil {
		return m.uploadErr
	}
	raw, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.objects[p]; exists {
		return remote.ErrAlreadyExists
	}
	m.objects[p] = raw
	return nil
}

func (m *memCloudFS) Download(_ context.Context, p string) (io.ReadCloser, error) {
	m.mu.Lock()
	raw, ok := m.objects[p]
	m.mu.Unlock()
	if !ok {
		return nil, errors.New("not found")
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), raw...))), nil
}

func (m *memCloudFS) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for k := range m.objects {
		if len(prefix) == 0 || (len(k) >= len(prefix) && k[:len(prefix)] == prefix) {
			keys = append(keys, k)
		}
	}
	return keys, nil
}

func (m *memCloudFS) Delete(_ context.Context, p string) error {
	m.mu.Lock()
	delete(m.objects, p)
	m.mu.Unlock()
	return nil
}

func (m *memCloudFS) Close() error { return nil }

func (m *memCloudFS) Stat(_ context.Context, p string) (remote.ObjectInfo, error) {
	m.mu.Lock()
	raw, ok := m.objects[p]
	m.mu.Unlock()
	if !ok {
		return remote.ObjectInfo{}, errors.New("not found")
	}
	return remote.ObjectInfo{
		Size:           int64(len(raw)),
		ETag:           `"mem-etag"`,
		ChecksumCRC32C: encodeCRC32C(0),
	}, nil
}

type nonExclusiveFS struct {
	*memCloudFS
}

func (n *nonExclusiveFS) UploadIfNotExists(_ context.Context, _ string, _ io.Reader) error {
	return nil
}

type plainFSOnly struct {
	remote.FS
}

func TestCommitReplicaManifest(t *testing.T) {
	ctx := context.Background()
	const manifestKey = "measure/sw_metric/seg-20260601/shard-0/replicas/node-1/manifests/snap-1.snp"

	baseManifest := &cloudReplicaManifest{
		SnapshotID:     "snap-1",
		Group:          "sw_metric",
		Catalog:        "CATALOG_MEASURE",
		Segment:        "seg-20260601",
		ShardID:        0,
		NodeID:         "node-1",
		SchemaRevision: 5,
		Parts:          []string{"0000000000000002", "0000000000000001"},
		Files: []cloudManifestFile{
			{Path: "parts/0000000000000001/meta.bin", Size: 128, ChecksumCRC32C: "aaa=="},
		},
	}

	t.Run("fresh_commit_and_matching_retry_recovery", func(t *testing.T) {
		fs := newMemCloudFS()
		require.NoError(t, commitReplicaManifest(ctx, fs, manifestKey, baseManifest))
		firstBytes := append([]byte(nil), fs.objects[manifestKey]...)

		// Simulate crash right after commit: identical retry hits ErrAlreadyExists and succeeds safely.
		require.NoError(t, commitReplicaManifest(ctx, fs, manifestKey, baseManifest))
		require.Equal(t, firstBytes, fs.objects[manifestKey])
	})

	t.Run("divergent_collision_pins_already_exists_without_overwrite", func(t *testing.T) {
		fs := newMemCloudFS()
		require.NoError(t, commitReplicaManifest(ctx, fs, manifestKey, baseManifest))
		firstBytes := append([]byte(nil), fs.objects[manifestKey]...)

		divergent := *baseManifest
		divergent.SchemaRevision = 9
		err := commitReplicaManifest(ctx, fs, manifestKey, &divergent)
		require.ErrorIs(t, err, remote.ErrAlreadyExists)
		require.ErrorContains(t, err, "diverges")
		require.Equal(t, firstBytes, fs.objects[manifestKey])
	})

	t.Run("corrupt_existing_manifest_errors", func(t *testing.T) {
		fs := newMemCloudFS()
		fs.objects[manifestKey] = []byte("{broken")
		err := commitReplicaManifest(ctx, fs, manifestKey, baseManifest)
		require.ErrorContains(t, err, "parse existing cloud manifest")
	})

	t.Run("concurrent_divergent_writers_exactly_one_wins", func(t *testing.T) {
		fs := newMemCloudFS()
		m2 := *baseManifest
		m2.SchemaRevision = 6

		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Add(2)
		go func() {
			defer wg.Done()
			errs[0] = commitReplicaManifest(ctx, fs, manifestKey, baseManifest)
		}()
		go func() {
			defer wg.Done()
			errs[1] = commitReplicaManifest(ctx, fs, manifestKey, &m2)
		}()
		wg.Wait()

		var wins, collisions int
		for _, err := range errs {
			if err == nil {
				wins++
				continue
			}
			if errors.Is(err, remote.ErrAlreadyExists) {
				collisions++
			}
		}
		require.Equal(t, 1, wins)
		require.Equal(t, 1, collisions)
	})

	t.Run("quota_error_and_non_exclusive_backend", func(t *testing.T) {
		fs := newMemCloudFS()
		fs.uploadErr = remote.ErrQuotaExceeded
		require.ErrorIs(t, commitReplicaManifest(ctx, fs, manifestKey, baseManifest), remote.ErrQuotaExceeded)

		plain := plainFSOnly{FS: &nonExclusiveFS{memCloudFS: newMemCloudFS()}}
		require.ErrorContains(t, commitReplicaManifest(ctx, plain, manifestKey, baseManifest), "does not support conditional")
	})
}
