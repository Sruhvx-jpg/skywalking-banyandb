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

package mirror

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

type memCASObject struct {
	data []byte
	etag string
}

type memCASFS struct {
	objects          map[string]memCASObject
	casFailRemaining int
	nextETag         int
	mu               sync.Mutex
}

func newMemCASFS() *memCASFS {
	return &memCASFS{objects: make(map[string]memCASObject)}
}

func (m *memCASFS) nextTagLocked() string {
	m.nextETag++
	return fmt.Sprintf(`"etag-%d"`, m.nextETag)
}

func (m *memCASFS) Upload(_ context.Context, p string, data io.Reader) error {
	raw, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objects[p] = memCASObject{data: raw, etag: m.nextTagLocked()}
	return nil
}

func (m *memCASFS) UploadIfNotExists(_ context.Context, p string, data io.Reader) error {
	raw, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.objects[p]; exists {
		return remote.ErrAlreadyExists
	}
	m.objects[p] = memCASObject{data: raw, etag: m.nextTagLocked()}
	return nil
}

func (m *memCASFS) UploadIfMatch(_ context.Context, p string, data io.Reader, expectedETag string) (remote.ObjectInfo, error) {
	raw, err := io.ReadAll(data)
	if err != nil {
		return remote.ObjectInfo{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.casFailRemaining > 0 {
		m.casFailRemaining--
		if cur, ok := m.objects[p]; ok {
			cur.etag = m.nextTagLocked()
			m.objects[p] = cur
		}
		return remote.ObjectInfo{}, remote.ErrPreconditionFailed
	}
	cur, exists := m.objects[p]
	if !exists || cur.etag != expectedETag {
		return remote.ObjectInfo{}, remote.ErrPreconditionFailed
	}
	newETag := m.nextTagLocked()
	m.objects[p] = memCASObject{data: raw, etag: newETag}
	return remote.ObjectInfo{
		Size: int64(len(raw)),
		ETag: newETag,
	}, nil
}

func (m *memCASFS) Download(_ context.Context, p string) (io.ReadCloser, error) {
	m.mu.Lock()
	obj, ok := m.objects[p]
	m.mu.Unlock()
	if !ok {
		return nil, errors.New("not found")
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), obj.data...))), nil
}

func (m *memCASFS) List(_ context.Context, prefix string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var keys []string
	for k := range m.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (m *memCASFS) Delete(_ context.Context, p string) error {
	m.mu.Lock()
	delete(m.objects, p)
	m.mu.Unlock()
	return nil
}

func (m *memCASFS) Close() error { return nil }

func (m *memCASFS) Stat(_ context.Context, p string) (remote.ObjectInfo, error) {
	m.mu.Lock()
	obj, ok := m.objects[p]
	m.mu.Unlock()
	if !ok {
		return remote.ObjectInfo{}, errors.New("not found")
	}
	return remote.ObjectInfo{
		Size: int64(len(obj.data)),
		ETag: obj.etag,
	}, nil
}

type plainRemoteFS struct {
	remote.FS
}

type condUploadOnlyFS struct {
	remote.FS
}

func (c condUploadOnlyFS) UploadIfNotExists(_ context.Context, _ string, _ io.Reader) error {
	return nil
}

type condUploadUpdateFS struct {
	condUploadOnlyFS
}

func (c condUploadUpdateFS) UploadIfMatch(_ context.Context, _ string, _ io.Reader, _ string) (remote.ObjectInfo, error) {
	return remote.ObjectInfo{}, nil
}

func sampleGroup(name string, catalog commonv1.Catalog, rev int64) *commonv1.Group {
	return &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: name, ModRevision: rev},
		Catalog:  catalog,
		ResourceOpts: &commonv1.ResourceOpts{
			ShardNum:        2,
			SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
			Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7},
			Stages: []*commonv1.LifecycleStage{
				{
					Name:            "cold",
					ShardNum:        2,
					SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
					Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 30},
					Close:           true,
					CloudStorage:    &commonv1.CloudStorage{Provider: "s3", Target: "b-cold", Prefix: "prod"},
				},
			},
		},
	}
}

func TestMarshalDecodeRoundTrip(t *testing.T) {
	now := time.Date(2026, 6, 10, 12, 0, 0, 0, time.UTC)
	begin := timestamppb.New(now.Add(-time.Hour))
	end := timestamppb.New(now.Add(time.Hour))

	res := Resources{
		Group: sampleGroup("sw_all", commonv1.Catalog_CATALOG_MEASURE, 5),
		IndexRules: []*databasev1.IndexRule{
			{
				Metadata: &commonv1.Metadata{Group: "sw_all", Name: "rule_b", ModRevision: 8},
				Tags:     []string{"service_id"},
				Type:     databasev1.IndexRule_TYPE_INVERTED,
			},
			{
				Metadata: &commonv1.Metadata{Group: "sw_all", Name: "rule_a", ModRevision: 6},
				Tags:     []string{"instance_id"},
				Type:     databasev1.IndexRule_TYPE_INVERTED,
			},
		},
		Measures: []*databasev1.Measure{
			{
				Metadata: &commonv1.Metadata{Group: "sw_all", Name: "service_cpm", ModRevision: 12},
				TagFamilies: []*databasev1.TagFamilySpec{{
					Name: "default",
					Tags: []*databasev1.TagSpec{{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING}},
				}},
				Fields: []*databasev1.FieldSpec{{
					Name:              "value",
					FieldType:         databasev1.FieldType_FIELD_TYPE_INT,
					EncodingMethod:    databasev1.EncodingMethod_ENCODING_METHOD_GORILLA,
					CompressionMethod: databasev1.CompressionMethod_COMPRESSION_METHOD_ZSTD,
				}},
				Entity:   &databasev1.Entity{TagNames: []string{"service_id"}},
				Interval: "1m",
			},
		},
		Streams: []*databasev1.Stream{
			{
				Metadata: &commonv1.Metadata{Group: "sw_all", Name: "segment_stream", ModRevision: 9},
				TagFamilies: []*databasev1.TagFamilySpec{{
					Name: "default",
					Tags: []*databasev1.TagSpec{{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING}},
				}},
				Entity: &databasev1.Entity{TagNames: []string{"trace_id"}},
			},
		},
		Traces: []*databasev1.Trace{
			{
				Metadata: &commonv1.Metadata{Group: "sw_all", Name: "span_trace", ModRevision: 11},
				Tags: []*databasev1.TraceTagSpec{
					{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "start_time", Type: databasev1.TagType_TAG_TYPE_INT},
				},
				TraceIdTagName:   "trace_id",
				SpanIdTagName:    "span_id",
				TimestampTagName: "start_time",
			},
		},
		IndexRuleBindings: []*databasev1.IndexRuleBinding{
			{
				Metadata: &commonv1.Metadata{Group: "sw_all", Name: "binding_1", ModRevision: 10},
				Rules:    []string{"rule_a", "rule_b"},
				Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_MEASURE, Name: "service_cpm"},
				BeginAt:  begin,
				ExpireAt: end,
			},
		},
		TopNAggregations: []*databasev1.TopNAggregation{
			{
				Metadata:       &commonv1.Metadata{Group: "sw_all", Name: "topn_cpm", ModRevision: 14},
				SourceMeasure:  &commonv1.Metadata{Group: "sw_all", Name: "service_cpm"},
				FieldName:      "value",
				FieldValueSort: modelv1.Sort_SORT_DESC,
				GroupByTagNames: []string{
					"service_id",
				},
				CountersNumber: 10,
				LruSize:        100,
			},
		},
	}

	snap, err := MarshalSnapshot(res, now)
	require.NoError(t, err)
	require.Equal(t, SnapshotSchemaVersion, snap.SchemaVersion)
	require.Equal(t, "sw_all", snap.GroupName)
	require.Equal(t, "measure", snap.Catalog)
	require.Equal(t, int64(14), snap.Revision)

	raw, err := json.Marshal(snap)
	require.NoError(t, err)

	parsed, err := DecodeSnapshot(raw)
	require.NoError(t, err)
	require.Equal(t, int64(14), parsed.Revision)
	require.Equal(t, "measure", parsed.CatalogDir)
	require.Equal(t, 8, parsed.ResourceCount())
	require.True(t, proto.Equal(res.Group, parsed.Group))
	require.Len(t, parsed.IndexRules, 2)
	// Sorted by metadata name.
	require.Equal(t, "rule_a", parsed.IndexRules[0].GetMetadata().GetName())
	require.Equal(t, "rule_b", parsed.IndexRules[1].GetMetadata().GetName())
	require.True(t, proto.Equal(res.Measures[0], parsed.Measures[0]))
	require.True(t, proto.Equal(res.Streams[0], parsed.Streams[0]))
	require.True(t, proto.Equal(res.Traces[0], parsed.Traces[0]))
	require.True(t, proto.Equal(res.IndexRuleBindings[0], parsed.IndexRuleBindings[0]))
	require.True(t, proto.Equal(res.TopNAggregations[0], parsed.TopNAggregations[0]))
}

func TestDecodeSnapshotValidationErrors(t *testing.T) {
	_, err := DecodeSnapshot([]byte("{broken"))
	require.ErrorContains(t, err, "unmarshal schema snapshot")

	_, err = DecodeSnapshot([]byte(`{"schema_version":99}`))
	require.ErrorContains(t, err, "unsupported schema snapshot version")

	_, err = DecodeSnapshot([]byte(`{"schema_version":1}`))
	require.ErrorContains(t, err, "missing group payload")

	_, err = DecodeSnapshot([]byte(`{"schema_version":1,"group":{}}`))
	require.ErrorContains(t, err, "missing metadata name")

	_, err = MarshalSnapshot(Resources{}, time.Now())
	require.ErrorContains(t, err, "group metadata is required")
}

func TestComputeRevision(t *testing.T) {
	require.Equal(t, int64(1), ComputeRevision(Resources{}))
	require.Equal(t, int64(1), ComputeRevision(Resources{
		Group: &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 0}},
	}))

	cases := []struct {
		name string
		res  Resources
		want int64
	}{
		{
			name: "group_highest",
			res: Resources{
				Group:      &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 20}},
				IndexRules: []*databasev1.IndexRule{{Metadata: &commonv1.Metadata{Name: "r", ModRevision: 5}}},
			},
			want: 20,
		},
		{
			name: "index_rule_highest",
			res: Resources{
				Group:      &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 5}},
				IndexRules: []*databasev1.IndexRule{{Metadata: &commonv1.Metadata{Name: "r", ModRevision: 21}}},
			},
			want: 21,
		},
		{
			name: "measure_highest",
			res: Resources{
				Group:    &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 5}},
				Measures: []*databasev1.Measure{{Metadata: &commonv1.Metadata{Name: "m", ModRevision: 22}}},
			},
			want: 22,
		},
		{
			name: "stream_highest",
			res: Resources{
				Group:   &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 5}},
				Streams: []*databasev1.Stream{{Metadata: &commonv1.Metadata{Name: "s", ModRevision: 23}}},
			},
			want: 23,
		},
		{
			name: "trace_highest",
			res: Resources{
				Group:  &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 5}},
				Traces: []*databasev1.Trace{{Metadata: &commonv1.Metadata{Name: "t", ModRevision: 24}}},
			},
			want: 24,
		},
		{
			name: "binding_highest",
			res: Resources{
				Group:             &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 5}},
				IndexRuleBindings: []*databasev1.IndexRuleBinding{{Metadata: &commonv1.Metadata{Name: "b", ModRevision: 25}}},
			},
			want: 25,
		},
		{
			name: "topn_highest",
			res: Resources{
				Group:            &commonv1.Group{Metadata: &commonv1.Metadata{Name: "g", ModRevision: 5}},
				TopNAggregations: []*databasev1.TopNAggregation{{Metadata: &commonv1.Metadata{Name: "n", ModRevision: 26}}},
			},
			want: 26,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, ComputeRevision(tc.res))
		})
	}
}

func TestSyncGroupSchemaCASAndRetries(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1741764000, 0).UTC()

	t.Run("guard_clauses", func(t *testing.T) {
		snap, err := MarshalSnapshot(Resources{Group: sampleGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE, 1)}, now)
		require.NoError(t, err)

		_, err = SyncGroupSchema(ctx, nil, snap)
		require.ErrorContains(t, err, "remote filesystem is nil")
		_, err = SyncGroupSchema(ctx, newMemCASFS(), nil)
		require.ErrorContains(t, err, "schema snapshot is nil")
		_, err = SyncGroupSchema(ctx, plainRemoteFS{FS: newMemCASFS()}, snap)
		require.ErrorContains(t, err, "ConditionalUploader")
		_, err = SyncGroupSchema(ctx, condUploadOnlyFS{FS: newMemCASFS()}, snap)
		require.ErrorContains(t, err, "ConditionalUpdater")
		_, err = SyncGroupSchema(ctx, condUploadUpdateFS{condUploadOnlyFS: condUploadOnlyFS{FS: newMemCASFS()}}, snap)
		require.ErrorContains(t, err, "StatFS")
	})

	t.Run("initial_create_cas_update_412_retry_and_stale_noop", func(t *testing.T) {
		rfs := newMemCASFS()
		snap5, err := MarshalSnapshot(Resources{Group: sampleGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE, 5)}, now)
		require.NoError(t, err)

		uploaded, err := SyncGroupSchema(ctx, rfs, snap5)
		require.NoError(t, err)
		require.True(t, uploaded)

		ptr, err := readLatestPointer(ctx, rfs, LatestKey("measure", "sw_metric"))
		require.NoError(t, err)
		require.Equal(t, int64(5), ptr.Revision)
		require.Equal(t, RevisionKey("measure", "sw_metric", 5), ptr.SnapshotKey)

		// Inject 2 consecutive 412 PreconditionFailed responses before CAS succeeds.
		rfs.mu.Lock()
		rfs.casFailRemaining = 2
		rfs.mu.Unlock()

		snap10, err := MarshalSnapshot(Resources{
			Group: sampleGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE, 5),
			Measures: []*databasev1.Measure{{
				Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "m1", ModRevision: 10},
			}},
		}, now.Add(time.Minute))
		require.NoError(t, err)

		uploaded, err = SyncGroupSchema(ctx, rfs, snap10)
		require.NoError(t, err)
		require.True(t, uploaded)

		ptr, err = readLatestPointer(ctx, rfs, LatestKey("measure", "sw_metric"))
		require.NoError(t, err)
		require.Equal(t, int64(10), ptr.Revision)
		require.Equal(t, RevisionKey("measure", "sw_metric", 10), ptr.SnapshotKey)

		// Same revision or stale lower revision is a no-op (uploaded=false) and keeps latest at 10.
		uploaded, err = SyncGroupSchema(ctx, rfs, snap10)
		require.NoError(t, err)
		require.False(t, uploaded)

		snap7, err := MarshalSnapshot(Resources{Group: sampleGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE, 7)}, now)
		require.NoError(t, err)
		uploaded, err = SyncGroupSchema(ctx, rfs, snap7)
		require.NoError(t, err)
		require.False(t, uploaded)

		ptr, err = readLatestPointer(ctx, rfs, LatestKey("measure", "sw_metric"))
		require.NoError(t, err)
		require.Equal(t, int64(10), ptr.Revision)
	})

	t.Run("exhausts_cas_attempts_after_max_412", func(t *testing.T) {
		rfs := newMemCASFS()
		snap1, err := MarshalSnapshot(Resources{Group: sampleGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE, 1)}, now)
		require.NoError(t, err)
		uploaded, err := SyncGroupSchema(ctx, rfs, snap1)
		require.NoError(t, err)
		require.True(t, uploaded)

		rfs.mu.Lock()
		rfs.casFailRemaining = maxCASAttempts + 1
		rfs.mu.Unlock()

		snap2, err := MarshalSnapshot(Resources{Group: sampleGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE, 2)}, now)
		require.NoError(t, err)
		uploaded, err = SyncGroupSchema(ctx, rfs, snap2)
		require.False(t, uploaded)
		require.ErrorContains(t, err, "exceeded")
	})
}

func TestLoadGroupSchemaFallbacks(t *testing.T) {
	ctx := context.Background()
	now := time.Unix(1741764000, 0).UTC()

	setupRevs := func(t *testing.T) *memCASFS {
		t.Helper()
		rfs := newMemCASFS()
		for _, rev := range []int64{3, 8} {
			snap, err := MarshalSnapshot(Resources{Group: sampleGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE, rev)}, now)
			require.NoError(t, err)
			uploaded, err := SyncGroupSchema(ctx, rfs, snap)
			require.NoError(t, err)
			require.True(t, uploaded)
		}
		return rfs
	}

	t.Run("loads_via_valid_latest_pointer", func(t *testing.T) {
		rfs := setupRevs(t)
		parsed, err := LoadGroupSchema(ctx, rfs, "measure", "sw_metric")
		require.NoError(t, err)
		require.Equal(t, int64(8), parsed.Revision)
	})

	t.Run("fallback_when_latest_missing", func(t *testing.T) {
		rfs := setupRevs(t)
		require.NoError(t, rfs.Delete(ctx, LatestKey("measure", "sw_metric")))

		parsed, err := LoadGroupSchema(ctx, rfs, "measure", "sw_metric")
		require.NoError(t, err)
		require.Equal(t, int64(8), parsed.Revision)
	})

	t.Run("fallback_when_latest_corrupt", func(t *testing.T) {
		rfs := setupRevs(t)
		require.NoError(t, rfs.Upload(ctx, LatestKey("measure", "sw_metric"), strings.NewReader("{corrupt")))

		parsed, err := LoadGroupSchema(ctx, rfs, "measure", "sw_metric")
		require.NoError(t, err)
		require.Equal(t, int64(8), parsed.Revision)
	})

	t.Run("fallback_when_latest_points_to_missing_rev_and_highest_rev_corrupt", func(t *testing.T) {
		rfs := setupRevs(t)
		// Point latest.json to a non-existent revision.
		badPtr, err := json.Marshal(LatestPointer{
			Revision:    99,
			SnapshotKey: RevisionKey("measure", "sw_metric", 99),
			UpdatedAt:   now,
		})
		require.NoError(t, err)
		require.NoError(t, rfs.Upload(ctx, LatestKey("measure", "sw_metric"), bytes.NewReader(badPtr)))
		// Also corrupt rev-8.json so fallback must skip rev-8 and recover rev-3.
		require.NoError(t, rfs.Upload(ctx, RevisionKey("measure", "sw_metric", 8), strings.NewReader("{corrupt")))

		parsed, err := LoadGroupSchema(ctx, rfs, "measure", "sw_metric")
		require.NoError(t, err)
		require.Equal(t, int64(3), parsed.Revision)
	})

	t.Run("error_when_no_valid_snapshot_exists", func(t *testing.T) {
		rfs := newMemCASFS()
		_, err := LoadGroupSchema(ctx, rfs, "measure", "missing")
		require.ErrorContains(t, err, "no valid schema snapshot found")
	})
}

func TestDiscoverSchemaGroups(t *testing.T) {
	ctx := context.Background()
	rfs := newMemCASFS()

	for _, key := range []string{
		"trace/sw_trace/schemas/latest.json",
		"measure/sw_metric/schemas/rev-1.json",
		"measure/sw_metric/schemas/latest.json",
		"stream/sw_stream/schemas/rev-5.json",
		"measure/sw_metric/seg-20260601/shard-0/replicas/node-1/manifests/snap-1.snp",
		"unrelated/key",
	} {
		require.NoError(t, rfs.Upload(ctx, key, strings.NewReader("{}")))
	}

	refs, err := DiscoverSchemaGroups(ctx, rfs)
	require.NoError(t, err)
	require.Equal(t, []GroupRef{
		{CatalogDir: "measure", GroupName: "sw_metric"},
		{CatalogDir: "stream", GroupName: "sw_stream"},
		{CatalogDir: "trace", GroupName: "sw_trace"},
	}, refs)
}
