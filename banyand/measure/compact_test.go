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

package measure

import (
	"context"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/api/common"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/protector"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

func TestCompactParts(t *testing.T) {
	fileSystem := fs.NewLocalFileSystem()
	srcRoot := t.TempDir()
	dstRoot := t.TempDir()

	p1 := partPath(srcRoot, 1)
	mp1 := generateMemPart()
	mp1.mustInitFromDataPoints(generateDatapointsForBlockSplit(1, 5))
	mp1.mustFlush(fileSystem, p1)
	releaseMemPart(mp1)

	p2 := partPath(srcRoot, 2)
	mp2 := generateMemPart()
	mp2.mustInitFromDataPoints(generateDatapointsForBlockSplit(6, 5))
	mp2.mustFlush(fileSystem, p2)
	releaseMemPart(mp2)

	t.Run("merges_multiple_parts_into_one", func(t *testing.T) {
		outPath, err := CompactParts(context.Background(), fileSystem, []string{p1, p2}, dstRoot, 10)
		require.NoError(t, err)
		require.Equal(t, partPath(dstRoot, 10), outPath)

		merged := mustOpenFilePart(10, dstRoot, fileSystem)
		defer merged.close()
		require.Equal(t, uint64(10), merged.partMetadata.TotalCount)
	})

	t.Run("single_part_noop", func(t *testing.T) {
		outPath, err := CompactParts(context.Background(), fileSystem, []string{p1}, dstRoot, 11)
		require.NoError(t, err)
		require.Equal(t, p1, outPath)
	})

	t.Run("guard_errors", func(t *testing.T) {
		_, err := CompactParts(context.Background(), fileSystem, nil, dstRoot, 12)
		require.ErrorIs(t, err, errNoPartToMerge)

		_, err = CompactParts(context.Background(), fileSystem, []string{p1, filepath.Join(srcRoot, "not-hex")}, dstRoot, 13)
		require.ErrorContains(t, err, "parse measure part id")
	})
}

func TestMergeLoop_PausesBelow20PctAndResumesWhenDiskRecovers(t *testing.T) {
	var freeBytes atomic.Uint64
	freeBytes.Store(100) // 10% free (< 20% watermark)

	root := t.TempDir()
	fileSystem := fs.NewLocalFileSystem()
	tst, err := newTSTable(
		fileSystem,
		root,
		common.Position{},
		logger.GetLogger("test"),
		timestamp.TimeRange{},
		option{
			flushTimeout: 10 * time.Millisecond,
			mergePolicy:  newMergePolicy(2, 1, 1024*1024*1024),
			protector:    protector.Nop{},
		},
		nil,
	)
	require.NoError(t, err)
	defer func() { _ = tst.Close() }()

	tst.diskWatermarks = storage.NewDiskWatermarks().WithUsageFunc(func(string) (storage.DiskUsageStats, error) {
		return storage.DiskUsageStats{TotalBytes: 1000, FreeBytes: freeBytes.Load()}, nil
	})

	// Flush 2 parts while disk is at 10% free (< 20%): compaction must stay paused.
	tst.mustAddDataPoints(generateDatapointsForBlockSplit(1, 3))
	tst.mustAddDataPoints(generateDatapointsForBlockSplit(4, 3))

	require.Eventually(t, func() bool {
		snp := tst.currentSnapshot()
		if snp == nil {
			return false
		}
		defer snp.decRef()
		return len(snp.parts) >= 2 && snp.parts[0].mp == nil && snp.parts[1].mp == nil
	}, 3*time.Second, 20*time.Millisecond)

	time.Sleep(150 * time.Millisecond)
	snp := tst.currentSnapshot()
	require.NotNil(t, snp)
	require.GreaterOrEqual(t, len(snp.parts), 2, "compaction must remain paused while free disk < 20%")
	snp.decRef()

	// Recover disk to 50% free (>= 20%) and trigger another flush: compaction must resume and merge.
	freeBytes.Store(500)
	tst.mustAddDataPoints(generateDatapointsForBlockSplit(7, 3))

	require.Eventually(t, func() bool {
		s := tst.currentSnapshot()
		if s == nil {
			return false
		}
		defer s.decRef()
		return len(s.parts) == 1 && s.parts[0].mp == nil
	}, 5*time.Second, 20*time.Millisecond)
}
