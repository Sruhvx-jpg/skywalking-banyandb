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
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/schema/mirror"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type auditMemCloudFS struct {
	*memCloudFS
	statOverride func(path string, base remote.ObjectInfo) remote.ObjectInfo
	uploadCalls  atomic.Int32
}

func newAuditMemCloudFS() *auditMemCloudFS {
	return &auditMemCloudFS{memCloudFS: newMemCloudFS()}
}

func (a *auditMemCloudFS) Upload(ctx context.Context, p string, data io.Reader) error {
	a.uploadCalls.Add(1)
	return a.memCloudFS.Upload(ctx, p, data)
}

func (a *auditMemCloudFS) Stat(ctx context.Context, p string) (remote.ObjectInfo, error) {
	a.mu.Lock()
	raw, ok := a.objects[p]
	a.mu.Unlock()
	if !ok {
		return a.memCloudFS.Stat(ctx, p)
	}
	info := remote.ObjectInfo{
		Size:           int64(len(raw)),
		ETag:           `"mem-etag"`,
		ChecksumCRC32C: encodeCRC32C(crc32.Checksum(raw, crc32cTable)),
	}
	if a.statOverride != nil {
		return a.statOverride(p, info), nil
	}
	return info, nil
}

func createFakeSegment(t *testing.T) string {
	t.Helper()
	segDir := filepath.Join(t.TempDir(), "seg-20260601")
	require.NoError(t, os.MkdirAll(filepath.Join(segDir, "sidx"), 0o700))
	require.NoError(t, os.MkdirAll(filepath.Join(segDir, "shard-0", "0000000000000001"), 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(segDir, "metadata"), []byte("seg-meta"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(segDir, "sidx", "0001.seg"), []byte("series-idx"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(segDir, "shard-0", "0000000000000001", "meta.bin"), []byte("part-meta"), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(segDir, "shard-0", "0000000000000001", "primary.bin"), []byte("part-data"), 0o600))
	return segDir
}

func TestCloudOffloader(t *testing.T) {
	ctx := context.Background()
	group := &GroupConfig{
		Group: &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_metric", ModRevision: 7},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
		},
		SelfNodeID: "node-1",
	}

	t.Run("uploads_verifies_commits_cleans_checkpoint_and_skips_second_pass", func(t *testing.T) {
		segDir := createFakeSegment(t)
		progressDir := t.TempDir()
		cloudFS := newAuditMemCloudFS()

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
			ProgressDir:        progressDir,
			PreUploadCompact:   false,
			PruneLocalReplicas: false,
		})
		require.NoError(t, err)

		require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-1"))
		require.Equal(t, int32(4), cloudFS.uploadCalls.Load())

		manifestKey := "measure/sw_metric/seg-20260601/shard-0/replicas/node-1/manifests/snap-1.snp"
		rawManifest, ok := cloudFS.objects[manifestKey]
		require.True(t, ok, "manifest must be committed")

		var got cloudReplicaManifest
		require.NoError(t, json.Unmarshal(rawManifest, &got))
		require.Equal(t, int64(7), got.SchemaRevision)
		require.Equal(t, []string{"0000000000000001"}, got.Parts)
		require.Len(t, got.Files, 4)

		// Checkpoint deleted after manifest commit.
		cpEntries, err := os.ReadDir(progressDir)
		require.NoError(t, err)
		require.Empty(t, cpEntries)

		// Second pass (prune=false) skips already-committed shard with zero new uploads.
		require.NoError(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-2"))
		require.Equal(t, int32(4), cloudFS.uploadCalls.Load())
	})

	t.Run("stat_size_or_crc_mismatch_aborts_before_manifest_commit", func(t *testing.T) {
		cases := []struct {
			name     string
			override func(string, remote.ObjectInfo) remote.ObjectInfo
			wantErr  string
		}{
			{
				name: "size_mismatch",
				override: func(_ string, info remote.ObjectInfo) remote.ObjectInfo {
					info.Size++
					return info
				},
				wantErr: "cloud size mismatch",
			},
			{
				name: "crc_mismatch",
				override: func(_ string, info remote.ObjectInfo) remote.ObjectInfo {
					info.ChecksumCRC32C = "corrupt=="
					return info
				},
				wantErr: "cloud CRC32C mismatch",
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				segDir := createFakeSegment(t)
				cloudFS := newAuditMemCloudFS()
				cloudFS.statOverride = tc.override

				offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{ProgressDir: t.TempDir()})
				require.NoError(t, err)

				err = offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-1")
				require.ErrorContains(t, err, tc.wantErr)

				manifestKey := "measure/sw_metric/seg-20260601/shard-0/replicas/node-1/manifests/snap-1.snp"
				_, committed := cloudFS.objects[manifestKey]
				require.False(t, committed, "manifest must not commit when Stat audit fails")
			})
		}
	})

	t.Run("quota_error_and_empty_node_id_guards", func(t *testing.T) {
		segDir := createFakeSegment(t)
		cloudFS := newAuditMemCloudFS()
		cloudFS.uploadErr = remote.ErrQuotaExceeded

		offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{ProgressDir: t.TempDir()})
		require.NoError(t, err)
		require.ErrorIs(t, offloader.offloadSegment(ctx, group, "20260601", segDir, "snap-1"), remote.ErrQuotaExceeded)

		noNode := *group
		noNode.SelfNodeID = ""
		require.ErrorContains(t, offloader.offloadSegment(ctx, &noNode, "20260601", segDir, "snap-1"), "self node ID is empty")
	})

	t.Run("offload_group_to_cloud_filters_expired_segments_and_commits", func(t *testing.T) {
		snapDir := filepath.Join(t.TempDir(), "20260610T000000")
		expiredSeg := filepath.Join(snapDir, "sw_metric", "seg-20260601")
		freshSeg := filepath.Join(snapDir, "sw_metric", "seg-20260609")
		for _, seg := range []string{expiredSeg, freshSeg} {
			require.NoError(t, os.MkdirAll(filepath.Join(seg, "shard-0", "0000000000000001"), 0o700))
			require.NoError(t, os.WriteFile(filepath.Join(seg, "shard-0", "0000000000000001", "meta.bin"), []byte("m"), 0o600))
		}

		cloudFS := newAuditMemCloudFS()
		svc := &lifecycleService{
			progressFilePath: filepath.Join(t.TempDir(), "progress.json"),
			cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
				return cloudFS, nil
			},
		}
		gc := &GroupConfig{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: "sw_metric", ModRevision: 3},
				Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			},
			SegmentInterval: dayInterval(1),
			CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
			SelfNodeID:      "node-1",
		}
		deadline := time.Date(2026, 6, 5, 0, 0, 0, 0, time.Local)
		tr := &timestamp.TimeRange{End: deadline, IncludeStart: true}

		committed, err := svc.offloadGroupToCloud(ctx, gc, snapDir, tr)
		require.NoError(t, err)
		require.Equal(t, []string{"20260601"}, committed)
		_, ok := cloudFS.objects["measure/sw_metric/seg-20260601/shard-0/replicas/node-1/manifests/20260610T000000.snp"]
		require.True(t, ok)
		_, freshCommitted := cloudFS.objects["measure/sw_metric/seg-20260609/shard-0/replicas/node-1/manifests/20260610T000000.snp"]
		require.False(t, freshCommitted)
	})

	t.Run("quota_single_increment_and_cooldown_skips_retry", func(t *testing.T) {
		snapDir := filepath.Join(t.TempDir(), "20260610T000000")
		expiredSeg := filepath.Join(snapDir, "sw_metric", "seg-20260601")
		require.NoError(t, os.MkdirAll(filepath.Join(expiredSeg, "shard-0", "0000000000000001"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(expiredSeg, "shard-0", "0000000000000001", "meta.bin"), []byte("m"), 0o600))

		quotaCounter := &spyCounter{}
		monitor := newCloudTransferMonitor(&cloudOffloadMetrics{
			remoteQuotaExceededTotal: quotaCounter,
		}, nil)
		cloudFS := newAuditMemCloudFS()
		cloudFS.uploadErr = remote.ErrQuotaExceeded

		svc := &lifecycleService{
			progressFilePath: filepath.Join(t.TempDir(), "progress.json"),
			cloudMonitor:     monitor,
			cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
				return cloudFS, nil
			},
		}
		gc := &GroupConfig{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: "sw_metric", ModRevision: 3},
				Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			},
			SegmentInterval: dayInterval(1),
			CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
			SelfNodeID:      "node-1",
		}
		tr := &timestamp.TimeRange{End: time.Date(2026, 6, 5, 0, 0, 0, 0, time.Local), IncludeStart: true}

		_, err := svc.offloadGroupToCloud(ctx, gc, snapDir, tr)
		require.ErrorIs(t, err, remote.ErrQuotaExceeded)
		require.Equal(t, float64(1), quotaCounter.total, "quota counter must increment exactly once")
		require.Equal(t, int32(1), cloudFS.uploadCalls.Load())

		// Second call during cooldown fails fast with zero S3 uploads.
		_, err = svc.offloadGroupToCloud(ctx, gc, snapDir, tr)
		require.ErrorIs(t, err, remote.ErrQuotaExceeded)
		require.Equal(t, int32(1), cloudFS.uploadCalls.Load(), "cooldown must skip S3 upload")
	})

	t.Run("cruise_logging_emits_one_summary_per_segment_and_watermark_transitions", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)

		snapDir := filepath.Join(t.TempDir(), "20260610T000000")
		segDir := filepath.Join(snapDir, "sw_metric", "seg-20260601")
		require.NoError(t, os.MkdirAll(filepath.Join(segDir, "shard-0", "0000000000000001"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(segDir, "metadata"), []byte("seg-meta"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(segDir, "shard-0", "0000000000000001", "meta.bin"), []byte("part-meta"), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(segDir, "shard-0", "0000000000000001", "primary.bin"), []byte("part-data"), 0o600))

		freeBytes := uint64(150) // 15% -> triggers compaction_paused transition on first check, then stays steady
		wm := storage.NewDiskWatermarks().WithUsageFunc(func(string) (storage.DiskUsageStats, error) {
			return storage.DiskUsageStats{TotalBytes: 1000, FreeBytes: freeBytes}, nil
		})

		cloudFS := newAuditMemCloudFS()
		svc := &lifecycleService{
			progressFilePath:   filepath.Join(t.TempDir(), "progress.json"),
			pruneLocalReplicas: true,
			cloudL:             logger.GetLogger("lifecycle", "cloud-offload"),
			diskWatermarks:     wm,
			cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
				return cloudFS, nil
			},
		}
		gc := &GroupConfig{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: "sw_metric", ModRevision: 3},
				Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			},
			SegmentInterval: dayInterval(1),
			CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
			SelfNodeID:      "node-1",
		}
		tr := &timestamp.TimeRange{End: time.Date(2026, 6, 5, 0, 0, 0, 0, time.Local), IncludeStart: true}

		var prunedSuffixes []string
		ok := svc.processCloudGroup(ctx, gc, snapDir, tr, func(suffixes []string) bool {
			prunedSuffixes = suffixes
			return true
		})
		require.True(t, ok)
		require.Equal(t, []string{"20260601"}, prunedSuffixes)
		require.Equal(t, int32(3), cloudFS.uploadCalls.Load())

		records := sink.matching("LIFECYCLE.CLOUD-OFFLOAD")
		// Exactly 1 disk watermark transition Warn (not 2 despite pre+post checks) + 1 Info segment summary (not 3 per-file lines).
		require.Len(t, records, 2)

		require.Equal(t, zerolog.WarnLevel, records[0].level)
		require.Equal(t, "normal", records[0].fields["from_state"])
		require.Equal(t, "compaction_paused", records[0].fields["to_state"])

		summary := records[1]
		require.Equal(t, zerolog.InfoLevel, summary.level)
		require.NotEmpty(t, summary.fields["op_id"])
		require.Equal(t, "sw_metric", summary.fields["group"])
		require.Equal(t, "measure", summary.fields["catalog"])
		require.Equal(t, "seg-20260601", summary.fields["segment"])
		require.Equal(t, float64(1), summary.fields["shards"])
		require.Equal(t, float64(1), summary.fields["parts_in"])
		require.Equal(t, float64(1), summary.fields["parts_out"])
		require.Equal(t, float64(3), summary.fields["files"])
		require.Equal(t, float64(len("seg-meta")+len("part-meta")+len("part-data")), summary.fields["bytes"])
		require.Contains(t, summary.fields, "duration")
		require.Equal(t, true, summary.fields["pruned"])
	})

	t.Run("pre_manifest_schema_sync_uploads_before_snp_and_stamps_max_child_revision", func(t *testing.T) {
		snapDir := filepath.Join(t.TempDir(), "20260610T000000")
		segDir := filepath.Join(snapDir, "sw_metric", "seg-20260601")
		require.NoError(t, os.MkdirAll(filepath.Join(segDir, "shard-0", "0000000000000001"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(segDir, "shard-0", "0000000000000001", "meta.bin"), []byte("m"), 0o600))

		cloudFS := newCASMemCloudFS()
		repo := &stubOffloadSchemaRepo{
			indexRules: []*databasev1.IndexRule{{
				Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "ir1", ModRevision: 9},
			}},
			measures: []*databasev1.Measure{{
				Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "cpm", ModRevision: 15},
			}},
			bindings: []*databasev1.IndexRuleBinding{{
				Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "irb1", ModRevision: 11},
			}},
		}

		svc := &lifecycleService{
			metadata:         repo,
			progressFilePath: filepath.Join(t.TempDir(), "progress.json"),
			cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
				return cloudFS, nil
			},
		}
		gc := &GroupConfig{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: "sw_metric", ModRevision: 3},
				Catalog:  commonv1.Catalog_CATALOG_MEASURE,
				ResourceOpts: &commonv1.ResourceOpts{
					Stages: []*commonv1.LifecycleStage{{
						Name:         "cold",
						Close:        true,
						CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
					}},
				},
			},
			SegmentInterval: dayInterval(1),
			CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
			SelfNodeID:      "node-1",
		}
		tr := &timestamp.TimeRange{End: time.Date(2026, 6, 5, 0, 0, 0, 0, time.Local), IncludeStart: true}

		committed, err := svc.offloadGroupToCloud(ctx, gc, snapDir, tr)
		require.NoError(t, err)
		require.Equal(t, []string{"20260601"}, committed)

		revKey := "measure/sw_metric/schemas/rev-15.json"
		latestKey := "measure/sw_metric/schemas/latest.json"
		manifestKey := "measure/sw_metric/seg-20260601/shard-0/replicas/node-1/manifests/20260610T000000.snp"

		_, hasRev := cloudFS.objects[revKey]
		_, hasLatest := cloudFS.objects[latestKey]
		rawManifest, hasManifest := cloudFS.objects[manifestKey]
		require.True(t, hasRev)
		require.True(t, hasLatest)
		require.True(t, hasManifest)

		// Verify schemas/rev-15.json and schemas/latest.json were committed BEFORE the .snp manifest.
		revIdx := cloudFS.uploadIndex(revKey)
		latestIdx := cloudFS.uploadIndex(latestKey)
		manifestIdx := cloudFS.uploadIndex(manifestKey)
		require.GreaterOrEqual(t, revIdx, 0)
		require.GreaterOrEqual(t, latestIdx, 0)
		require.Greater(t, manifestIdx, revIdx)
		require.Greater(t, manifestIdx, latestIdx)

		var manifest cloudReplicaManifest
		require.NoError(t, json.Unmarshal(rawManifest, &manifest))
		require.Equal(t, int64(15), manifest.SchemaRevision)

		loaded, err := mirror.LoadGroupSchema(ctx, cloudFS, "measure", "sw_metric")
		require.NoError(t, err)
		require.Equal(t, int64(15), loaded.Revision)
		require.Len(t, loaded.Measures, 1)
		require.Len(t, loaded.IndexRules, 1)
		require.Len(t, loaded.IndexRuleBindings, 1)
	})

	t.Run("pre_manifest_schema_sync_failure_aborts_before_manifest_commit", func(t *testing.T) {
		snapDir := filepath.Join(t.TempDir(), "20260610T000000")
		segDir := filepath.Join(snapDir, "sw_metric", "seg-20260601")
		require.NoError(t, os.MkdirAll(filepath.Join(segDir, "shard-0", "0000000000000001"), 0o700))
		require.NoError(t, os.WriteFile(filepath.Join(segDir, "shard-0", "0000000000000001", "meta.bin"), []byte("m"), 0o600))

		cloudFS := newCASMemCloudFS()
		cloudFS.uploadErr = errors.New("schema sync failed")
		svc := &lifecycleService{
			metadata:         &stubOffloadSchemaRepo{},
			progressFilePath: filepath.Join(t.TempDir(), "progress.json"),
			cloudFSFactory: func(context.Context, *commonv1.CloudStorage) (remote.FS, error) {
				return cloudFS, nil
			},
		}
		gc := &GroupConfig{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: "sw_metric", ModRevision: 3},
				Catalog:  commonv1.Catalog_CATALOG_MEASURE,
				ResourceOpts: &commonv1.ResourceOpts{
					Stages: []*commonv1.LifecycleStage{{
						Name:         "cold",
						Close:        true,
						CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
					}},
				},
			},
			SegmentInterval: dayInterval(1),
			CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b1"},
			SelfNodeID:      "node-1",
		}
		tr := &timestamp.TimeRange{End: time.Date(2026, 6, 5, 0, 0, 0, 0, time.Local), IncludeStart: true}

		_, err := svc.offloadGroupToCloud(ctx, gc, snapDir, tr)
		require.Error(t, err)
		_, hasManifest := cloudFS.objects["measure/sw_metric/seg-20260601/shard-0/replicas/node-1/manifests/20260610T000000.snp"]
		require.False(t, hasManifest)
	})
}

type casMemCloudFS struct {
	*auditMemCloudFS
	orderMu     sync.Mutex
	uploadOrder []string
}

func newCASMemCloudFS() *casMemCloudFS {
	return &casMemCloudFS{auditMemCloudFS: newAuditMemCloudFS()}
}

func (c *casMemCloudFS) recordKey(p string) {
	c.orderMu.Lock()
	c.uploadOrder = append(c.uploadOrder, p)
	c.orderMu.Unlock()
}

func (c *casMemCloudFS) uploadIndex(p string) int {
	c.orderMu.Lock()
	defer c.orderMu.Unlock()
	for i, k := range c.uploadOrder {
		if k == p {
			return i
		}
	}
	return -1
}

func (c *casMemCloudFS) UploadIfNotExists(ctx context.Context, p string, data io.Reader) error {
	if err := c.auditMemCloudFS.UploadIfNotExists(ctx, p, data); err != nil {
		return err
	}
	c.recordKey(p)
	return nil
}

func (c *casMemCloudFS) UploadIfMatch(ctx context.Context, p string, data io.Reader, expectedETag string) (remote.ObjectInfo, error) {
	if c.uploadErr != nil {
		return remote.ObjectInfo{}, c.uploadErr
	}
	info, err := c.Stat(ctx, p)
	if err != nil || info.ETag != expectedETag {
		return remote.ObjectInfo{}, remote.ErrPreconditionFailed
	}
	raw, err := io.ReadAll(data)
	if err != nil {
		return remote.ObjectInfo{}, err
	}
	c.mu.Lock()
	c.objects[p] = raw
	c.mu.Unlock()
	c.recordKey(p)
	return c.Stat(ctx, p)
}

type stubOffloadSchemaRepo struct {
	metadata.Repo
	indexRules []*databasev1.IndexRule
	measures   []*databasev1.Measure
	bindings   []*databasev1.IndexRuleBinding
	topNs      []*databasev1.TopNAggregation
}

func (r *stubOffloadSchemaRepo) IndexRuleRegistry() schema.IndexRule {
	return &stubOffloadIndexRuleReg{rules: r.indexRules}
}

func (r *stubOffloadSchemaRepo) IndexRuleBindingRegistry() schema.IndexRuleBinding {
	return &stubOffloadBindingReg{bindings: r.bindings}
}

func (r *stubOffloadSchemaRepo) MeasureRegistry() schema.Measure {
	return &stubOffloadMeasureReg{measures: r.measures}
}

func (r *stubOffloadSchemaRepo) TopNAggregationRegistry() schema.TopNAggregation {
	return &stubOffloadTopNReg{topNs: r.topNs}
}

type stubOffloadIndexRuleReg struct {
	schema.IndexRule
	rules []*databasev1.IndexRule
}

func (s *stubOffloadIndexRuleReg) ListIndexRule(context.Context, schema.ListOpt) ([]*databasev1.IndexRule, error) {
	return s.rules, nil
}

type stubOffloadBindingReg struct {
	schema.IndexRuleBinding
	bindings []*databasev1.IndexRuleBinding
}

func (s *stubOffloadBindingReg) ListIndexRuleBinding(context.Context, schema.ListOpt) ([]*databasev1.IndexRuleBinding, error) {
	return s.bindings, nil
}

type stubOffloadMeasureReg struct {
	schema.Measure
	measures []*databasev1.Measure
}

func (s *stubOffloadMeasureReg) ListMeasure(context.Context, schema.ListOpt) ([]*databasev1.Measure, error) {
	return s.measures, nil
}

type stubOffloadTopNReg struct {
	schema.TopNAggregation
	topNs []*databasev1.TopNAggregation
}

func (s *stubOffloadTopNReg) ListTopNAggregation(context.Context, schema.ListOpt) ([]*databasev1.TopNAggregation, error) {
	return s.topNs, nil
}
