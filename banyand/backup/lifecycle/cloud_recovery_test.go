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
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	pkgfs "github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type mpuAbortCall struct {
	prefix    string
	olderThan time.Duration
}

type recoveryMemCloudFS struct {
	*auditMemCloudFS
	abortErr      error
	uploadHook    func(ctx context.Context, path string) error
	abortCalls    []mpuAbortCall
	deletedKeys   []string
	abortStats    remote.IncompleteUploadCleanupStats
	abortMu       sync.Mutex
	uploadCounter atomic.Int32
}

func newRecoveryMemCloudFS() *recoveryMemCloudFS {
	return &recoveryMemCloudFS{auditMemCloudFS: newAuditMemCloudFS()}
}

func (r *recoveryMemCloudFS) Upload(ctx context.Context, p string, data io.Reader) error {
	r.uploadCounter.Add(1)
	if r.uploadHook != nil {
		if err := r.uploadHook(ctx, p); err != nil {
			return err
		}
	}
	return r.auditMemCloudFS.Upload(ctx, p, data)
}

func (r *recoveryMemCloudFS) Delete(ctx context.Context, p string) error {
	r.abortMu.Lock()
	r.deletedKeys = append(r.deletedKeys, p)
	r.abortMu.Unlock()
	return r.auditMemCloudFS.Delete(ctx, p)
}

func (r *recoveryMemCloudFS) AbortIncompleteUploads(_ context.Context, prefix string, olderThan time.Duration) error {
	_, err := r.AbortIncompleteUploadsWithStats(context.Background(), prefix, olderThan)
	return err
}

func (r *recoveryMemCloudFS) AbortIncompleteUploadsWithStats(
	_ context.Context,
	prefix string,
	olderThan time.Duration,
) (remote.IncompleteUploadCleanupStats, error) {
	r.abortMu.Lock()
	r.abortCalls = append(r.abortCalls, mpuAbortCall{prefix: prefix, olderThan: olderThan})
	stats := r.abortStats
	err := r.abortErr
	r.abortMu.Unlock()
	return stats, err
}

func (r *recoveryMemCloudFS) getAbortCalls() []mpuAbortCall {
	r.abortMu.Lock()
	defer r.abortMu.Unlock()
	return append([]mpuAbortCall(nil), r.abortCalls...)
}

func (r *recoveryMemCloudFS) getDeletedKeys() []string {
	r.abortMu.Lock()
	defer r.abortMu.Unlock()
	return append([]string(nil), r.deletedKeys...)
}

var _ remote.IncompleteUploadStatsCleaner = (*recoveryMemCloudFS)(nil)

type labeledCounterCall struct {
	labels []string
	delta  float64
}

type labeledSpyCounter struct {
	calls []labeledCounterCall
	total float64
	mu    sync.Mutex
}

func (c *labeledSpyCounter) Inc(delta float64, labels ...string) {
	c.mu.Lock()
	c.total += delta
	c.calls = append(c.calls, labeledCounterCall{delta: delta, labels: append([]string(nil), labels...)})
	c.mu.Unlock()
}

func (*labeledSpyCounter) Delete(...string) bool { return true }

func newTestCloudGroup(name string) *GroupConfig {
	return &GroupConfig{
		Group: &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: name, ModRevision: 7},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
		},
		SegmentInterval: dayInterval(1),
		AccumulatedTTL:  dayInterval(1),
		CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b1", Prefix: "cluster-a"},
		SelfNodeID:      "node-1",
	}
}

func seedCompletedEntry(t *testing.T, cloudFS *recoveryMemCloudFS, localPath, remoteKey string, putRemote bool) cloudUploadedFile {
	t.Helper()
	size, crc, err := computeFileCRC32C(localPath)
	require.NoError(t, err)
	if putRemote {
		raw, readErr := os.ReadFile(localPath)
		require.NoError(t, readErr)
		cloudFS.mu.Lock()
		cloudFS.objects[remoteKey] = raw
		cloudFS.mu.Unlock()
	}
	return cloudUploadedFile{
		RemoteKey:      remoteKey,
		ETag:           `"mem-etag"`,
		ChecksumCRC32C: crc,
		Size:           size,
	}
}

func TestCloudRecoveryModes(t *testing.T) {
	ctx := context.Background()
	group := newTestCloudGroup("sw_metric")
	replicaPrefix := buildReplicaPrefix(group.Catalog, group.Metadata.Name, "20260601", 0, group.SelfNodeID)

	t.Run("auto_mode_skips_stat_verified_and_reuploads_missing_or_mismatched", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newRecoveryMemCloudFS()

		interruptedCounter := &labeledSpyCounter{}
		monitor := newCloudTransferMonitor(&cloudOffloadMetrics{
			interruptedSessionTotal: interruptedCounter,
		}, logger.GetLogger("lifecycle", "cloud-offload"))

		// Pre-seed checkpoint with 3 files:
		// 1) metadata: present in S3 with matching size + CRC -> MUST skip
		// 2) sidx/0001.seg: missing in S3 -> MUST re-upload
		// 3) parts/0000000000000001/meta.bin: corrupted in S3 (CRC mismatch) -> MUST re-upload
		// 4) parts/0000000000000001/primary.bin: not in CompletedFiles -> MUST upload
		metaEntry := seedCompletedEntry(t, cloudFS, filepath.Join(segDir, "metadata"), replicaPrefix+"metadata", true)
		sidxEntry := seedCompletedEntry(t, cloudFS, filepath.Join(segDir, "sidx", "0001.seg"), replicaPrefix+"sidx/0001.seg", false)
		partMetaEntry := seedCompletedEntry(t, cloudFS, filepath.Join(segDir, "shard-0", "0000000000000001", "meta.bin"), replicaPrefix+"parts/0000000000000001/meta.bin", true)
		// Corrupt remote bytes of partMetaEntry (same length, wrong CRC32C).
		cloudFS.objects[partMetaEntry.RemoteKey] = []byte("CORRUPTED")

		cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
		require.NoError(t, saveCloudOffloadProgress(cpPath, &cloudOffloadProgress{
			Catalog:       "measure",
			Group:         "sw_metric",
			Segment:       "seg-20260601",
			ShardID:       0,
			NodeID:        "node-1",
			ReplicaPrefix: replicaPrefix,
			Status:        "UPLOADING",
			CompletedFiles: map[string]cloudUploadedFile{
				"metadata":                        metaEntry,
				"sidx/0001.seg":                   sidxEntry,
				"parts/0000000000000001/meta.bin": partMetaEntry,
			},
		}))

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			Monitor:        monitor,
			RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
			ProgressDir:    progressDir,
			ResumeMode:     resumeModeAuto,
		})
		require.NoError(t, err)

		require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-auto"))
		// 1 skipped + 3 uploaded (missing, corrupted, unrecorded).
		require.Equal(t, int32(3), cloudFS.uploadCalls.Load())
		require.Equal(t, float64(1), interruptedCounter.total)

		// Manifest contains all 4 files with valid remote CRC32C.
		rawManifest, ok := cloudFS.objects[replicaPrefix+"manifests/snap-auto.snp"]
		require.True(t, ok)
		var manifest cloudReplicaManifest
		require.NoError(t, json.Unmarshal(rawManifest, &manifest))
		require.Len(t, manifest.Files, 4)

		// Checkpoint removed on commit.
		loaded, err := loadCloudOffloadProgress(cpPath)
		require.NoError(t, err)
		require.Nil(t, loaded)

		// Cruise log assertion on LIFECYCLE.CLOUD-RECOVERY.
		records := sink.matching("LIFECYCLE.CLOUD-RECOVERY")
		require.Len(t, records, 1)
		require.Equal(t, zerolog.InfoLevel, records[0].level)
		require.NotEmpty(t, records[0].fields["op_id"])
		require.Equal(t, "sw_metric", records[0].fields["group"])
		require.Equal(t, "seg-20260601", records[0].fields["segment"])
		require.Equal(t, "auto", records[0].fields["mode"])
		require.Equal(t, float64(1), records[0].fields["resumed_files"])
		require.Contains(t, records[0].fields, "duration")
	})

	t.Run("p0_4_auto_mode_reuploads_when_local_file_bytes_changed_since_crash", func(t *testing.T) {
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newRecoveryMemCloudFS()

		// Record metadata file as uploaded BEFORE local mutation.
		metaPath := filepath.Join(segDir, "metadata")
		metaEntry := seedCompletedEntry(t, cloudFS, metaPath, replicaPrefix+"metadata", true)

		// Mutate local file bytes after crash (e.g. compaction mode changed or file updated).
		require.NoError(t, os.WriteFile(metaPath, []byte("new-seg-meta-v2"), 0o600))
		wantSize, wantCRC, err := computeFileCRC32C(metaPath)
		require.NoError(t, err)

		cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
		require.NoError(t, saveCloudOffloadProgress(cpPath, &cloudOffloadProgress{
			Group:   "sw_metric",
			Segment: "seg-20260601",
			ShardID: 0,
			NodeID:  "node-1",
			Status:  "UPLOADING",
			CompletedFiles: map[string]cloudUploadedFile{
				"metadata": metaEntry,
			},
		}))

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
			ProgressDir:    progressDir,
			ResumeMode:     resumeModeAuto,
		})
		require.NoError(t, err)

		require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-mut"))
		// All 4 files must be uploaded (stale metadata was NOT skipped).
		require.Equal(t, int32(4), cloudFS.uploadCalls.Load())
		require.Equal(t, []byte("new-seg-meta-v2"), cloudFS.objects[replicaPrefix+"metadata"])

		var manifest cloudReplicaManifest
		require.NoError(t, json.Unmarshal(cloudFS.objects[replicaPrefix+"manifests/snap-mut.snp"], &manifest))
		for _, f := range manifest.Files {
			if f.Path == "metadata" {
				require.Equal(t, wantSize, f.Size)
				require.Equal(t, wantCRC, f.ChecksumCRC32C)
			}
		}
	})

	t.Run("restart_mode_aborts_mpus_purges_staged_preserves_manifests_and_reuploads", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newRecoveryMemCloudFS()
		cloudFS.abortStats = remote.IncompleteUploadCleanupStats{Aborted: 2, Failed: 0}

		// Seed a staged remote file AND an unrelated shard's manifest to prove strict scoping.
		cloudFS.objects[replicaPrefix+"parts/stale/old.bin"] = []byte("stale")
		otherManifestKey := "measure/sw_metric/seg-20260601/shard-1/replicas/node-1/manifests/other.snp"
		cloudFS.objects[otherManifestKey] = []byte("keep-other")

		cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
		require.NoError(t, saveCloudOffloadProgress(cpPath, &cloudOffloadProgress{
			Group:   "sw_metric",
			Segment: "seg-20260601",
			ShardID: 0,
			NodeID:  "node-1",
			Status:  "UPLOADING",
		}))

		abortedCounter := &labeledSpyCounter{}
		monitor := newCloudTransferMonitor(&cloudOffloadMetrics{
			orphanMPUAbortedTotal: abortedCounter,
		}, nil)

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			Monitor:        monitor,
			RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
			ProgressDir:    progressDir,
			ResumeMode:     resumeModeRestart,
		})
		require.NoError(t, err)

		require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-restart"))

		// Verify AbortIncompleteUploads called strictly scoped to replicaPrefix with olderThan == 0.
		calls := cloudFS.getAbortCalls()
		require.Len(t, calls, 1)
		require.Equal(t, replicaPrefix, calls[0].prefix)
		require.Equal(t, time.Duration(0), calls[0].olderThan)

		// Staged file deleted, other shard manifest preserved, all 4 files freshly uploaded.
		_, staleStillThere := cloudFS.objects[replicaPrefix+"parts/stale/old.bin"]
		require.False(t, staleStillThere)
		_, otherStillThere := cloudFS.objects[otherManifestKey]
		require.True(t, otherStillThere)
		require.Equal(t, int32(4), cloudFS.uploadCalls.Load())
		require.Equal(t, float64(2), abortedCounter.total)

		// Verify deleteStagedReplicaObjects explicitly skips manifests/*.snp defense-in-depth.
		cloudFS.objects[replicaPrefix+"parts/temp.bin"] = []byte("x")
		require.NoError(t, offloader.deleteStagedReplicaObjects(ctx, replicaPrefix))
		_, manifestStillThere := cloudFS.objects[replicaPrefix+"manifests/snap-restart.snp"]
		require.True(t, manifestStillThere, "manifests/*.snp must NEVER be deleted")
		_, tempStillThere := cloudFS.objects[replicaPrefix+"parts/temp.bin"]
		require.False(t, tempStillThere)

		// Cruise log assertion.
		records := sink.matching("LIFECYCLE.CLOUD-RECOVERY")
		require.Len(t, records, 1)
		require.Equal(t, zerolog.InfoLevel, records[0].level)
		require.Equal(t, "restart", records[0].fields["mode"])
		require.Equal(t, float64(2), records[0].fields["aborted"])
		require.Equal(t, float64(0), records[0].fields["failed"])
	})

	t.Run("restart_mode_mpu_abort_failure_retains_checkpoint_and_skips_delete_and_upload", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newRecoveryMemCloudFS()
		cloudFS.abortErr = errors.New("s3 unavailable")
		cloudFS.abortStats = remote.IncompleteUploadCleanupStats{Aborted: 1, Failed: 2}
		cloudFS.objects[replicaPrefix+"parts/staged.bin"] = []byte("staged")

		cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
		require.NoError(t, saveCloudOffloadProgress(cpPath, &cloudOffloadProgress{
			Group:   "sw_metric",
			Segment: "seg-20260601",
			ShardID: 0,
			NodeID:  "node-1",
			Status:  "UPLOADING",
		}))

		errCounter := &labeledSpyCounter{}
		monitor := newCloudTransferMonitor(&cloudOffloadMetrics{
			orphanMPUCleanupErrorsTotal: errCounter,
		}, nil)

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			Monitor:        monitor,
			RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
			ProgressDir:    progressDir,
			ResumeMode:     resumeModeRestart,
		})
		require.NoError(t, err)

		err = offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-fail")
		require.ErrorContains(t, err, "s3 unavailable")

		// Checkpoint MUST be retained.
		loaded, loadErr := loadCloudOffloadProgress(cpPath)
		require.NoError(t, loadErr)
		require.NotNil(t, loaded)

		// Staged file MUST NOT be deleted, replacement uploads MUST NOT start.
		_, stagedStillThere := cloudFS.objects[replicaPrefix+"parts/staged.bin"]
		require.True(t, stagedStillThere)
		require.Empty(t, cloudFS.getDeletedKeys())
		require.Equal(t, int32(0), cloudFS.uploadCalls.Load())
		require.Equal(t, float64(1), errCounter.total)

		// Cruise error log emitted.
		records := sink.matching("LIFECYCLE.CLOUD-RECOVERY")
		require.Len(t, records, 1)
		require.Equal(t, zerolog.ErrorLevel, records[0].level)
		require.Equal(t, "restart", records[0].fields["mode"])
		require.Equal(t, float64(1), records[0].fields["aborted"])
		require.Equal(t, float64(2), records[0].fields["failed"])
		require.NotEmpty(t, records[0].fields["error"])
	})

	t.Run("restart_mode_respects_exclusive_replica_kernel_lock", func(t *testing.T) {
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newRecoveryMemCloudFS()

		cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
		require.NoError(t, saveCloudOffloadProgress(cpPath, &cloudOffloadProgress{
			Group:   "sw_metric",
			Segment: "seg-20260601",
			ShardID: 0,
			NodeID:  "node-1",
			Status:  "UPLOADING",
		}))

		// Hold kernel flock externally on the same replica lock file.
		lockPath := replicaLockFilePath(progressDir, "sw_metric", "20260601", 0)
		held, err := acquireReplicaLock(lockPath)
		require.NoError(t, err)
		defer func() { _ = held.Close() }()

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
			ProgressDir:    progressDir,
			ResumeMode:     resumeModeRestart,
		})
		require.NoError(t, err)

		err = offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-locked")
		require.ErrorIs(t, err, pkgfs.ErrLockHeld)
		require.Empty(t, cloudFS.getAbortCalls())
		require.Equal(t, int32(0), cloudFS.uploadCalls.Load())
	})

	t.Run("crash_loop_escalates_auto_to_halt_and_alert_after_3_cycles_and_resets_on_progress", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newRecoveryMemCloudFS()
		cloudFS.uploadErr = errors.New("poisoned block")

		interruptedCounter := &labeledSpyCounter{}
		monitor := newCloudTransferMonitor(&cloudOffloadMetrics{
			interruptedSessionTotal: interruptedCounter,
		}, nil)

		cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
		require.NoError(t, saveCloudOffloadProgress(cpPath, &cloudOffloadProgress{
			Group:   "sw_metric",
			Segment: "seg-20260601",
			ShardID: 0,
			NodeID:  "node-1",
			Status:  "UPLOADING",
		}))

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			Monitor:        monitor,
			RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
			ProgressDir:    progressDir,
			ResumeMode:     resumeModeAuto,
		})
		require.NoError(t, err)

		// 3 consecutive crash-recovery cycles with zero forward progress stay in auto mode.
		for attempt := 1; attempt <= 3; attempt++ {
			err = offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-loop")
			require.ErrorContains(t, err, "poisoned block")
			require.NotErrorIs(t, err, errCloudGroupHalted)

			cp, loadErr := loadCloudOffloadProgress(cpPath)
			require.NoError(t, loadErr)
			require.Equal(t, attempt, cp.RetryCount)
			require.False(t, cp.Halted)
		}

		// 4th cycle (after 3 failed recovery cycles) escalates auto -> halt-and-alert.
		err = offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-loop")
		require.ErrorIs(t, err, errCloudGroupHalted)

		cp, loadErr := loadCloudOffloadProgress(cpPath)
		require.NoError(t, loadErr)
		require.True(t, cp.Halted)
		require.Equal(t, 4, cp.RetryCount)

		records := sink.matching("LIFECYCLE.CLOUD-RECOVERY")
		last := records[len(records)-1]
		require.Equal(t, zerolog.ErrorLevel, last.level)
		require.Equal(t, "halt-and-alert", last.fields["mode"])
		require.Equal(t, float64(4), last.fields["retry_count"])

		// Forward progress test: when file 1 succeeds and file 2 fails, retry_count resets to 0.
		cp.Halted = false
		cp.RetryCount = 2
		require.NoError(t, saveCloudOffloadProgress(cpPath, cp))
		cloudFS.uploadErr = nil
		var uploadedCount int
		cloudFS.uploadHook = func(_ context.Context, _ string) error {
			uploadedCount++
			if uploadedCount == 2 {
				return errors.New("crash on file 2")
			}
			return nil
		}
		err = offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-progress")
		require.ErrorContains(t, err, "crash on file 2")

		cpAfterProgress, loadErr := loadCloudOffloadProgress(cpPath)
		require.NoError(t, loadErr)
		require.Equal(t, 0, cpAfterProgress.RetryCount, "forward progress must reset retry_count")
		require.Len(t, cpAfterProgress.CompletedFiles, 1)
	})

	t.Run("corrupt_checkpoint_falls_back_to_restart_in_auto_and_halts_in_halt_mode", func(t *testing.T) {
		t.Run("auto_falls_back_to_restart", func(t *testing.T) {
			sink := attachLifecycleLogSink(t)
			segDir := createFakeSegment(t)
			progressDir := t.TempDir()
			cloudFS := newRecoveryMemCloudFS()
			cloudFS.objects[replicaPrefix+"parts/stale.bin"] = []byte("stale")

			cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
			require.NoError(t, os.WriteFile(cpPath, []byte("{corrupt-json"), 0o600))

			offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
				RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
				ProgressDir:    progressDir,
				ResumeMode:     resumeModeAuto,
			})
			require.NoError(t, err)

			require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-corrupt"))
			require.Len(t, cloudFS.getAbortCalls(), 1)
			require.Equal(t, replicaPrefix, cloudFS.getAbortCalls()[0].prefix)
			require.Equal(t, time.Duration(0), cloudFS.getAbortCalls()[0].olderThan)
			_, staleStillThere := cloudFS.objects[replicaPrefix+"parts/stale.bin"]
			require.False(t, staleStillThere)
			require.Equal(t, int32(4), cloudFS.uploadCalls.Load())

			records := sink.matching("LIFECYCLE.CLOUD-RECOVERY")
			require.GreaterOrEqual(t, len(records), 2)
			require.Equal(t, zerolog.WarnLevel, records[0].level)
			require.Equal(t, "restart", records[0].fields["mode"])
		})

		t.Run("halt_and_alert_halts_instead_of_restarting", func(t *testing.T) {
			segDir := createFakeSegment(t)
			progressDir := t.TempDir()
			cloudFS := newRecoveryMemCloudFS()

			cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
			require.NoError(t, os.WriteFile(cpPath, []byte("{corrupt-json"), 0o600))

			offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
				RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
				ProgressDir:    progressDir,
				ResumeMode:     resumeModeHaltAndAlert,
			})
			require.NoError(t, err)

			err = offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-corrupt-halt")
			require.ErrorIs(t, err, errCloudGroupHalted)
			require.Empty(t, cloudFS.getAbortCalls())
			require.Equal(t, int32(0), cloudFS.uploadCalls.Load())
		})
	})

	t.Run("p0_3_already_committed_shard_cleans_stale_checkpoint_across_all_modes", func(t *testing.T) {
		for _, mode := range []string{resumeModeAuto, resumeModeRestart, resumeModeHaltAndAlert} {
			t.Run(mode, func(t *testing.T) {
				segDir := createFakeSegment(t)
				progressDir := t.TempDir()
				cloudFS := newRecoveryMemCloudFS()
				cloudFS.objects[replicaPrefix+"manifests/snap-done.snp"] = []byte(`{"snapshot_id":"snap-done"}`)

				cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
				require.NoError(t, os.WriteFile(cpPath, []byte("{corrupt-or-stale"), 0o600))

				offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
					RecoveryLogger: logger.GetLogger("lifecycle", "cloud-recovery"),
					ProgressDir:    progressDir,
					ResumeMode:     mode,
				})
				require.NoError(t, err)

				require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-next"))
				require.Empty(t, cloudFS.getAbortCalls())
				require.Empty(t, cloudFS.getDeletedKeys())
				require.Equal(t, int32(0), cloudFS.uploadCalls.Load())
				_, statErr := os.Stat(cpPath)
				require.True(t, os.IsNotExist(statErr), "stale checkpoint must be deleted when shard is already committed")
			})
		}
	})

	t.Run("enforces_max_upload_lifetime_deadline_on_upload_context", func(t *testing.T) {
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newRecoveryMemCloudFS()

		var sawDeadline bool
		cloudFS.uploadHook = func(uploadCtx context.Context, _ string) error {
			deadline, ok := uploadCtx.Deadline()
			require.True(t, ok, "upload context must have deadline when maxUploadLifetime > 0")
			remaining := time.Until(deadline)
			require.Greater(t, remaining, time.Duration(0))
			require.LessOrEqual(t, remaining, 5*time.Second)
			sawDeadline = true
			return nil
		}

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			RecoveryLogger:    logger.GetLogger("lifecycle", "cloud-recovery"),
			ProgressDir:       progressDir,
			MaxUploadLifetime: 5 * time.Second,
		})
		require.NoError(t, err)

		require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-deadline"))
		require.True(t, sawDeadline)
	})
}

func TestCloudRecoveryCooldownDoesNotIncrementRetryCount(t *testing.T) {
	ctx := context.Background()
	snapDir := filepath.Join(t.TempDir(), "20260610T000000")
	segDir := filepath.Join(snapDir, "sw_metric", "seg-20260601")
	require.NoError(t, os.MkdirAll(filepath.Join(segDir, "shard-0", "0000000000000001"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(segDir, "shard-0", "0000000000000001", "meta.bin"), []byte("m"), 0o600))

	progressDir := t.TempDir()
	cpPath := filepath.Join(progressDir, cloudProgressFileName("sw_metric", "20260601", 0))
	require.NoError(t, saveCloudOffloadProgress(cpPath, &cloudOffloadProgress{
		Group:      "sw_metric",
		Segment:    "seg-20260601",
		ShardID:    0,
		NodeID:     "node-1",
		Status:     "UPLOADING",
		RetryCount: 1,
	}))

	monitor := newCloudTransferMonitor(&cloudOffloadMetrics{}, nil)
	monitor.recordUpload("op-q", "b1", "sw_metric", "seg-20260601", 0, time.Second, remote.ErrQuotaExceeded)

	cloudFS := newRecoveryMemCloudFS()
	svc := &lifecycleService{
		progressFilePath: filepath.Join(progressDir, "progress.json"),
		resumeMode:       resumeModeAuto,
		cloudMonitor:     monitor,
		cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
			return cloudFS, nil
		},
	}
	gc := newTestCloudGroup("sw_metric")
	tr := &timestamp.TimeRange{End: time.Date(2026, 6, 5, 0, 0, 0, 0, time.Local), IncludeStart: true}

	_, err := svc.offloadGroupToCloud(ctx, gc, snapDir, tr)
	require.ErrorIs(t, err, remote.ErrQuotaExceeded)

	cp, loadErr := loadCloudOffloadProgress(cpPath)
	require.NoError(t, loadErr)
	require.Equal(t, 1, cp.RetryCount, "cooldown short-circuit must not increment retry_count")
}

func TestScheduledOrphanMPUSweep(t *testing.T) {
	ctx := context.Background()
	makeCloudGroup := func(name, target, prefix string) *commonv1.Group {
		return &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: name},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				Stages: []*commonv1.LifecycleStage{
					{
						Name: "cold",
						CloudStorage: &commonv1.CloudStorage{
							Provider: "s3",
							Target:   target,
							Prefix:   prefix,
						},
					},
				},
			},
		}
	}

	t.Run("deduplicates_targets_never_uses_zero_ttl_and_logs_summary", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		cloudFS := newRecoveryMemCloudFS()
		cloudFS.abortStats = remote.IncompleteUploadCleanupStats{Aborted: 3, Failed: 0}

		abortedCounter := &labeledSpyCounter{}
		svc := &lifecycleService{
			orphanMPUTTL:      24 * time.Hour,
			maxUploadLifetime: 2 * time.Hour,
			recoveryL:         logger.GetLogger("lifecycle", "cloud-recovery"),
			cloudMonitor: newCloudTransferMonitor(&cloudOffloadMetrics{
				orphanMPUAbortedTotal: abortedCounter,
			}, nil),
			cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
				return cloudFS, nil
			},
		}

		groups := []*commonv1.Group{
			makeCloudGroup("g1", "bucket-a", "cluster-1"),
			makeCloudGroup("g2", "bucket-a", "cluster-1"), // duplicate target+prefix -> swept once
			makeCloudGroup("g3", "bucket-b", "cluster-2"),
		}

		require.NoError(t, svc.runOrphanMPUSweep(ctx, groups))
		calls := cloudFS.getAbortCalls()
		require.Len(t, calls, 2)
		for _, call := range calls {
			require.Equal(t, 24*time.Hour, call.olderThan)
			require.NotEqual(t, time.Duration(0), call.olderThan)
		}
		require.Equal(t, float64(6), abortedCounter.total)

		records := sink.matching("LIFECYCLE.CLOUD-RECOVERY")
		require.Len(t, records, 2)
		require.Equal(t, zerolog.InfoLevel, records[0].level)
		require.Equal(t, "scheduled-sweep", records[0].fields["mode"])
		require.Equal(t, float64(3), records[0].fields["aborted"])
		require.Equal(t, float64(0), records[0].fields["failed"])
		require.NotEmpty(t, records[0].fields["op_id"])
		require.Contains(t, records[0].fields, "duration")
	})

	t.Run("403_permission_denied_is_non_fatal_warns_iam_actions_and_increments_metric", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		deniedFS := newRecoveryMemCloudFS()
		deniedFS.abortErr = remote.ErrCleanupPermissionDenied
		healthyFS := newRecoveryMemCloudFS()
		healthyFS.abortStats = remote.IncompleteUploadCleanupStats{Aborted: 1}

		errCounter := &labeledSpyCounter{}
		abortedCounter := &labeledSpyCounter{}
		svc := &lifecycleService{
			orphanMPUTTL:      24 * time.Hour,
			maxUploadLifetime: 2 * time.Hour,
			recoveryL:         logger.GetLogger("lifecycle", "cloud-recovery"),
			cloudMonitor: newCloudTransferMonitor(&cloudOffloadMetrics{
				orphanMPUAbortedTotal:       abortedCounter,
				orphanMPUCleanupErrorsTotal: errCounter,
			}, nil),
			cloudFSFactory: func(_ context.Context, cs *commonv1.CloudStorage) (remote.FS, error) {
				if cs.GetTarget() == "bucket-denied" {
					return deniedFS, nil
				}
				return healthyFS, nil
			},
		}

		groups := []*commonv1.Group{
			makeCloudGroup("g-denied", "bucket-denied", "p1"),
			makeCloudGroup("g-ok", "bucket-ok", "p2"),
		}
		require.NoError(t, svc.runOrphanMPUSweep(ctx, groups))

		// Second target still swept after 403 on first target.
		require.Len(t, healthyFS.getAbortCalls(), 1)
		require.Equal(t, float64(1), abortedCounter.total)
		require.Equal(t, float64(1), errCounter.total)
		require.Equal(t, []string{"bucket-denied", "g-denied", "permission_denied"}, errCounter.calls[0].labels)

		records := sink.matching("LIFECYCLE.CLOUD-RECOVERY")
		require.Len(t, records, 2)
		require.Equal(t, zerolog.WarnLevel, records[0].level)
		msg, _ := records[0].fields["message"].(string)
		require.True(t, strings.Contains(msg, "s3:ListBucketMultipartUploads"))
		require.True(t, strings.Contains(msg, "s3:AbortMultipartUpload"))
		require.True(t, strings.Contains(msg, "s3:ListMultipartUploadParts"))
	})

	t.Run("rejects_unsafe_ttl_bounds_and_once_per_interval_guard_prevents_resweep", func(t *testing.T) {
		cloudFS := newRecoveryMemCloudFS()
		svc := &lifecycleService{
			orphanMPUTTL:      3 * time.Hour, // == 2h + 1h safety margin -> unsafe
			maxUploadLifetime: 2 * time.Hour,
			cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
				return cloudFS, nil
			},
		}
		groups := []*commonv1.Group{makeCloudGroup("g1", "bucket-a", "p1")}
		require.ErrorContains(t, svc.runOrphanMPUSweep(ctx, groups), "must strictly exceed")
		require.Empty(t, cloudFS.getAbortCalls())

		// Fix TTL and verify maybeRunOrphanMPUSweep runs once within 24h interval.
		svc.orphanMPUTTL = 24 * time.Hour
		svc.maybeRunOrphanMPUSweep(ctx, groups)
		svc.maybeRunOrphanMPUSweep(ctx, groups)
		require.Len(t, cloudFS.getAbortCalls(), 1)
	})
}

func TestStaleCloudCompactScratchCleanupOnPreRun(t *testing.T) {
	scratchDir := t.TempDir()
	stale1 := filepath.Join(scratchDir, cloudCompactScratchPrefix+"111")
	stale2 := filepath.Join(scratchDir, cloudCompactScratchPrefix+"222")
	unrelated := filepath.Join(scratchDir, "other-dir")
	for _, dir := range []string{stale1, stale2, unrelated} {
		require.NoError(t, os.MkdirAll(dir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "part.bin"), []byte("x"), 0o600))
	}

	svc := NewService(nil, observability.BypassRegistry, nil).(*lifecycleService)
	svc.lifecycleScratchDir = scratchDir
	require.NoError(t, svc.PreRun(context.Background()))

	_, err := os.Stat(stale1)
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(stale2)
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(unrelated)
	require.NoError(t, err, "unrelated directory must not be removed")
}

type fakeCloudActionRepo struct {
	metadata.Repo
	groupReg *fakeCloudGroupRegistry
	nodeReg  *fakeCloudNodeRegistry
}

func (f *fakeCloudActionRepo) GroupRegistry() schema.Group { return f.groupReg }
func (f *fakeCloudActionRepo) NodeRegistry() schema.Node   { return f.nodeReg }

type fakeCloudGroupRegistry struct {
	schema.Group
	groups []*commonv1.Group
}

func (f *fakeCloudGroupRegistry) ListGroup(context.Context) ([]*commonv1.Group, error) {
	return f.groups, nil
}

type fakeCloudNodeRegistry struct {
	schema.Node
	nodes []*databasev1.Node
}

func (f *fakeCloudNodeRegistry) ListNode(context.Context, databasev1.Role) ([]*databasev1.Node, error) {
	return f.nodes, nil
}

func TestHaltAndAlertDoesNotWedgeHealthyGroupAcrossCycles(t *testing.T) {
	ctx := context.Background()
	progressDir := t.TempDir()
	reportDir := t.TempDir()
	cloudFS := newRecoveryMemCloudFS()

	makeGroup := func(name string) *commonv1.Group {
		return &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: name, ModRevision: 1},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval(1),
				Ttl:             dayInterval(1),
				Stages: []*commonv1.LifecycleStage{
					{
						Name:            "cold",
						ShardNum:        1,
						SegmentInterval: dayInterval(1),
						Ttl:             dayInterval(30),
						Close:           true,
						CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
					},
				},
			},
		}
	}

	repo := &fakeCloudActionRepo{
		groupReg: &fakeCloudGroupRegistry{groups: []*commonv1.Group{makeGroup("groupA"), makeGroup("groupB")}},
		nodeReg: &fakeCloudNodeRegistry{
			nodes: []*databasev1.Node{
				{
					Metadata:    &commonv1.Metadata{Name: "data-node-1"},
					GrpcAddress: "127.0.0.1:17912",
					Labels:      map[string]string{"type": "hot"},
				},
			},
		},
	}

	// Pre-seed interrupted checkpoint for groupA so halt-and-alert freezes groupA.
	cpA := filepath.Join(progressDir, cloudProgressFileName("groupA", "20260601", 0))
	require.NoError(t, saveCloudOffloadProgress(cpA, &cloudOffloadProgress{
		Group:   "groupA",
		Segment: "seg-20260601",
		ShardID: 0,
		NodeID:  "data-node-1",
		Status:  "UPLOADING",
	}))

	// Create Cycle 1 snapshot with expired seg-20260601 for both groupA and groupB.
	snap1 := filepath.Join(t.TempDir(), "snap-cycle-1")
	for _, gName := range []string{"groupA", "groupB"} {
		partDir := filepath.Join(snap1, gName, "seg-20260601", "shard-0", "0000000000000001")
		require.NoError(t, os.MkdirAll(partDir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(partDir, "meta.bin"), []byte("c1-"+gName), 0o600))
	}

	// Create Cycle 2 snapshot with a fresh expired seg-20260602 for groupB.
	snap2 := filepath.Join(t.TempDir(), "snap-cycle-2")
	for _, pair := range [][2]string{{"groupA", "seg-20260601"}, {"groupB", "seg-20260602"}} {
		partDir := filepath.Join(snap2, pair[0], pair[1], "shard-0", "0000000000000001")
		require.NoError(t, os.MkdirAll(partDir, 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(partDir, "meta.bin"), []byte("c2-"+pair[0]), 0o600))
	}

	svc := &lifecycleService{
		metadata:           repo,
		l:                  logger.GetLogger("lifecycle"),
		cloudL:             logger.GetLogger("lifecycle", "cloud-offload"),
		recoveryL:          logger.GetLogger("lifecycle", "cloud-recovery"),
		gRPCAddr:           "127.0.0.1:17912",
		progressFilePath:   filepath.Join(progressDir, "lifecycle-progress.json"),
		reportDir:          reportDir,
		resumeMode:         resumeModeHaltAndAlert,
		orphanMPUTTL:       24 * time.Hour,
		maxUploadLifetime:  2 * time.Hour,
		pruneLocalReplicas: false,
		cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
			return cloudFS, nil
		},
	}

	// Seed legacy progress with snap1 so action() skips gRPC snapshot RPC and executes full cycle logic.
	p1 := NewProgress(svc.progressFilePath, svc.l)
	p1.SnapshotMeasureDir = snap1
	p1.Save(svc.progressFilePath, svc.l)

	err := svc.action(ctx)
	require.ErrorIs(t, err, errCloudGroupHalted)

	// Legacy progress.json MUST be removed (NOT wedged by halted groupA).
	_, statErr := os.Stat(svc.progressFilePath)
	require.True(t, os.IsNotExist(statErr), "legacy progress.json must be cleared when only cloud groups halted")

	// groupB offloaded seg-20260601; groupA remained halted with zero manifests.
	_, okB1 := cloudFS.objects["measure/groupB/seg-20260601/shard-0/replicas/data-node-1/manifests/snap-cycle-1.snp"]
	require.True(t, okB1)
	_, okA1 := cloudFS.objects["measure/groupA/seg-20260601/shard-0/replicas/data-node-1/manifests/snap-cycle-1.snp"]
	require.False(t, okA1)

	// Cycle 2: seed snap2 (simulating fresh snapshot taken because legacy progress.json was cleared).
	p2 := NewProgress(svc.progressFilePath, svc.l)
	p2.SnapshotMeasureDir = snap2
	p2.Save(svc.progressFilePath, svc.l)

	err = svc.action(ctx)
	require.ErrorIs(t, err, errCloudGroupHalted)

	// groupB MUST offload its fresh Cycle 2 segment seg-20260602 while groupA stays frozen!
	_, okB2 := cloudFS.objects["measure/groupB/seg-20260602/shard-0/replicas/data-node-1/manifests/snap-cycle-2.snp"]
	require.True(t, okB2, "healthy groupB must continue offloading fresh segments on Cycle 2")
	_, okA2 := cloudFS.objects["measure/groupA/seg-20260601/shard-0/replicas/data-node-1/manifests/snap-cycle-2.snp"]
	require.False(t, okA2, "halted groupA must stay frozen until operator resumes")
}
