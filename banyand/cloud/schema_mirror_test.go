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

package cloud

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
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
	"github.com/apache/skywalking-banyandb/banyand/queue"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/schema/mirror"
)

type mirrorMemObject struct {
	data []byte
	etag string
}

type mirrorMemFS struct {
	objects   map[string]mirrorMemObject
	uploadErr error
	nextETag  int
	mu        sync.Mutex
}

func newMirrorMemFS() *mirrorMemFS {
	return &mirrorMemFS{objects: make(map[string]mirrorMemObject)}
}

func (m *mirrorMemFS) nextTagLocked() string {
	m.nextETag++
	return fmt.Sprintf(`"etag-%d"`, m.nextETag)
}

func (m *mirrorMemFS) Upload(_ context.Context, p string, data io.Reader) error {
	if m.uploadErr != nil {
		return m.uploadErr
	}
	raw, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	m.mu.Lock()
	m.objects[p] = mirrorMemObject{data: raw, etag: m.nextTagLocked()}
	m.mu.Unlock()
	return nil
}

func (m *mirrorMemFS) UploadIfNotExists(_ context.Context, p string, data io.Reader) error {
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
	m.objects[p] = mirrorMemObject{data: raw, etag: m.nextTagLocked()}
	return nil
}

func (m *mirrorMemFS) UploadIfMatch(_ context.Context, p string, data io.Reader, expectedETag string) (remote.ObjectInfo, error) {
	if m.uploadErr != nil {
		return remote.ObjectInfo{}, m.uploadErr
	}
	raw, err := io.ReadAll(data)
	if err != nil {
		return remote.ObjectInfo{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	cur, exists := m.objects[p]
	if !exists || cur.etag != expectedETag {
		return remote.ObjectInfo{}, remote.ErrPreconditionFailed
	}
	tag := m.nextTagLocked()
	m.objects[p] = mirrorMemObject{data: raw, etag: tag}
	return remote.ObjectInfo{Size: int64(len(raw)), ETag: tag}, nil
}

func (m *mirrorMemFS) Download(_ context.Context, p string) (io.ReadCloser, error) {
	m.mu.Lock()
	obj, ok := m.objects[p]
	m.mu.Unlock()
	if !ok {
		return nil, errors.New("not found")
	}
	return io.NopCloser(bytes.NewReader(append([]byte(nil), obj.data...))), nil
}

func (m *mirrorMemFS) List(_ context.Context, prefix string) ([]string, error) {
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

func (m *mirrorMemFS) Delete(_ context.Context, p string) error {
	m.mu.Lock()
	delete(m.objects, p)
	m.mu.Unlock()
	return nil
}

func (m *mirrorMemFS) Close() error { return nil }

func (m *mirrorMemFS) Stat(_ context.Context, p string) (remote.ObjectInfo, error) {
	m.mu.Lock()
	obj, ok := m.objects[p]
	m.mu.Unlock()
	if !ok {
		return remote.ObjectInfo{}, errors.New("not found")
	}
	return remote.ObjectInfo{Size: int64(len(obj.data)), ETag: obj.etag}, nil
}

type stubMirrorRepo struct {
	metadata.Repo
	groups           map[string]*commonv1.Group
	listGroupsErr    error
	indexRules       map[string][]*databasev1.IndexRule
	measures         map[string][]*databasev1.Measure
	streams          map[string][]*databasev1.Stream
	traces           map[string][]*databasev1.Trace
	bindings         map[string][]*databasev1.IndexRuleBinding
	topNs            map[string][]*databasev1.TopNAggregation
	registeredName   string
	registeredKinds  schema.Kind
	registeredHandle schema.EventHandler
	mu               sync.RWMutex
}

func newStubMirrorRepo() *stubMirrorRepo {
	return &stubMirrorRepo{
		groups:     make(map[string]*commonv1.Group),
		indexRules: make(map[string][]*databasev1.IndexRule),
		measures:   make(map[string][]*databasev1.Measure),
		streams:    make(map[string][]*databasev1.Stream),
		traces:     make(map[string][]*databasev1.Trace),
		bindings:   make(map[string][]*databasev1.IndexRuleBinding),
		topNs:      make(map[string][]*databasev1.TopNAggregation),
	}
}

func (r *stubMirrorRepo) RegisterHandler(name string, kind schema.Kind, handler schema.EventHandler) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.registeredName = name
	r.registeredKinds = kind
	r.registeredHandle = handler
}

func (r *stubMirrorRepo) GroupRegistry() schema.Group { return &stubMirrorGroupReg{repo: r} }
func (r *stubMirrorRepo) IndexRuleRegistry() schema.IndexRule {
	return &stubMirrorIndexRuleReg{repo: r}
}
func (r *stubMirrorRepo) IndexRuleBindingRegistry() schema.IndexRuleBinding {
	return &stubMirrorBindingReg{repo: r}
}
func (r *stubMirrorRepo) MeasureRegistry() schema.Measure { return &stubMirrorMeasureReg{repo: r} }
func (r *stubMirrorRepo) StreamRegistry() schema.Stream   { return &stubMirrorStreamReg{repo: r} }
func (r *stubMirrorRepo) TraceRegistry() schema.Trace     { return &stubMirrorTraceReg{repo: r} }
func (r *stubMirrorRepo) TopNAggregationRegistry() schema.TopNAggregation {
	return &stubMirrorTopNReg{repo: r}
}

type stubMirrorGroupReg struct {
	schema.Group
	repo *stubMirrorRepo
}

func (g *stubMirrorGroupReg) GetGroup(_ context.Context, name string) (*commonv1.Group, error) {
	g.repo.mu.RLock()
	defer g.repo.mu.RUnlock()
	grp, ok := g.repo.groups[name]
	if !ok {
		return nil, schema.ErrGRPCResourceNotFound
	}
	return grp, nil
}

func (g *stubMirrorGroupReg) ListGroup(_ context.Context) ([]*commonv1.Group, error) {
	g.repo.mu.RLock()
	defer g.repo.mu.RUnlock()
	if g.repo.listGroupsErr != nil {
		return nil, g.repo.listGroupsErr
	}
	out := make([]*commonv1.Group, 0, len(g.repo.groups))
	for _, grp := range g.repo.groups {
		out = append(out, grp)
	}
	return out, nil
}

type stubMirrorIndexRuleReg struct {
	schema.IndexRule
	repo *stubMirrorRepo
}

func (s *stubMirrorIndexRuleReg) ListIndexRule(_ context.Context, opt schema.ListOpt) ([]*databasev1.IndexRule, error) {
	s.repo.mu.RLock()
	defer s.repo.mu.RUnlock()
	return append([]*databasev1.IndexRule(nil), s.repo.indexRules[opt.Group]...), nil
}

type stubMirrorBindingReg struct {
	schema.IndexRuleBinding
	repo *stubMirrorRepo
}

func (s *stubMirrorBindingReg) ListIndexRuleBinding(_ context.Context, opt schema.ListOpt) ([]*databasev1.IndexRuleBinding, error) {
	s.repo.mu.RLock()
	defer s.repo.mu.RUnlock()
	return append([]*databasev1.IndexRuleBinding(nil), s.repo.bindings[opt.Group]...), nil
}

type stubMirrorMeasureReg struct {
	schema.Measure
	repo *stubMirrorRepo
}

func (s *stubMirrorMeasureReg) ListMeasure(_ context.Context, opt schema.ListOpt) ([]*databasev1.Measure, error) {
	s.repo.mu.RLock()
	defer s.repo.mu.RUnlock()
	return append([]*databasev1.Measure(nil), s.repo.measures[opt.Group]...), nil
}

type stubMirrorStreamReg struct {
	schema.Stream
	repo *stubMirrorRepo
}

func (s *stubMirrorStreamReg) ListStream(_ context.Context, opt schema.ListOpt) ([]*databasev1.Stream, error) {
	s.repo.mu.RLock()
	defer s.repo.mu.RUnlock()
	return append([]*databasev1.Stream(nil), s.repo.streams[opt.Group]...), nil
}

type stubMirrorTraceReg struct {
	schema.Trace
	repo *stubMirrorRepo
}

func (s *stubMirrorTraceReg) ListTrace(_ context.Context, opt schema.ListOpt) ([]*databasev1.Trace, error) {
	s.repo.mu.RLock()
	defer s.repo.mu.RUnlock()
	return append([]*databasev1.Trace(nil), s.repo.traces[opt.Group]...), nil
}

type stubMirrorTopNReg struct {
	schema.TopNAggregation
	repo *stubMirrorRepo
}

func (s *stubMirrorTopNReg) ListTopNAggregation(_ context.Context, opt schema.ListOpt) ([]*databasev1.TopNAggregation, error) {
	s.repo.mu.RLock()
	defer s.repo.mu.RUnlock()
	return append([]*databasev1.TopNAggregation(nil), s.repo.topNs[opt.Group]...), nil
}

func TestCollectAndSyncGroupSchemaSnapshot(t *testing.T) {
	ctx := context.Background()
	repo := newStubMirrorRepo()

	localGroup := makeTestGroup("local_group", commonv1.Catalog_CATALOG_STREAM, &commonv1.LifecycleStage{Name: "warm"})
	localGroup.Metadata.ModRevision = 4
	repo.groups["local_group"] = localGroup

	cloudGroup := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
		&commonv1.LifecycleStage{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold", Prefix: "prod"}},
	)
	cloudGroup.Metadata.ModRevision = 3
	repo.groups["sw_metric"] = cloudGroup
	repo.indexRules["sw_metric"] = []*databasev1.IndexRule{{
		Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "ir1", ModRevision: 9},
		Tags:     []string{"svc"},
	}}
	repo.measures["sw_metric"] = []*databasev1.Measure{{
		Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "m1", ModRevision: 15},
	}}
	repo.bindings["sw_metric"] = []*databasev1.IndexRuleBinding{{
		Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "irb1", ModRevision: 11},
		Rules:    []string{"ir1"},
		Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_MEASURE, Name: "m1"},
	}}
	repo.topNs["sw_metric"] = []*databasev1.TopNAggregation{{
		Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "top1", ModRevision: 12},
	}}

	snap, err := CollectGroupSchemaSnapshot(ctx, repo, "missing")
	require.NoError(t, err)
	require.Nil(t, snap)

	snap, err = CollectGroupSchemaSnapshot(ctx, repo, "local_group")
	require.NoError(t, err)
	require.Nil(t, snap)

	rfs := newMirrorMemFS()
	snap, uploaded, err := SyncGroupSchemaSnapshot(ctx, repo, cloudGroup, rfs)
	require.NoError(t, err)
	require.True(t, uploaded)
	require.NotNil(t, snap)
	require.Equal(t, int64(15), snap.Revision)
	require.Equal(t, 5, snapshotResourceCount(snap))

	loaded, err := mirror.LoadGroupSchema(ctx, rfs, "measure", "sw_metric")
	require.NoError(t, err)
	require.Equal(t, int64(15), loaded.Revision)
	require.Len(t, loaded.Measures, 1)
	require.Len(t, loaded.IndexRules, 1)
	require.Len(t, loaded.IndexRuleBindings, 1)
	require.Len(t, loaded.TopNAggregations, 1)
}

func TestSchemaMirrorServiceLifecycleEventsAndCruiseLogging(t *testing.T) {
	ctx := context.Background()

	t.Run("ignores_non_cloud_and_mirrors_cloud_on_events_with_cruise_logging", func(t *testing.T) {
		sink := attachCloudLogSink(t)
		repo := newStubMirrorRepo()

		localGroup := makeTestGroup("local_stream", commonv1.Catalog_CATALOG_STREAM, &commonv1.LifecycleStage{Name: "warm"})
		localGroup.Metadata.ModRevision = 2
		repo.groups["local_stream"] = localGroup

		cloudGroup := makeTestGroup("sw_metric", commonv1.Catalog_CATALOG_MEASURE,
			&commonv1.LifecycleStage{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}},
		)
		cloudGroup.Metadata.ModRevision = 5
		repo.groups["sw_metric"] = cloudGroup

		rfs := newMirrorMemFS()
		var fsCalls atomic.Int32
		svc := NewSchemaMirrorService(repo)
		svc.debounceDelay = 5 * time.Millisecond
		svc.fsFactory = func(_ context.Context, _ *commonv1.CloudStorage, _ string, _ bool) (remote.FS, error) {
			fsCalls.Add(1)
			return rfs, nil
		}
		t.Cleanup(svc.GracefulStop)

		require.NoError(t, svc.PreRun(ctx))
		wantKinds := schema.KindGroup |
			schema.KindMeasure |
			schema.KindStream |
			schema.KindTrace |
			schema.KindIndexRule |
			schema.KindIndexRuleBinding |
			schema.KindTopNAggregation
		require.Equal(t, "cloud-schema-mirror", repo.registeredName)
		require.Equal(t, wantKinds, repo.registeredKinds)
		require.Equal(t, int32(1), fsCalls.Load())

		// Initial startup sync emitted 1 Info cruise record for sw_metric (local_stream ignored).
		records := sink.matching("CLOUD.SCHEMA-MIRROR")
		require.Len(t, records, 1)
		require.Equal(t, zerolog.InfoLevel, records[0].level)
		require.NotEmpty(t, records[0].fields["op_id"])
		require.Equal(t, "sw_metric", records[0].fields["group"])
		require.Equal(t, float64(5), records[0].fields["revision"])
		require.Equal(t, float64(1), records[0].fields["resources"])
		require.Contains(t, records[0].fields, "duration")

		// Updating local_stream triggers zero remote FS calls.
		svc.OnAddOrUpdate(schema.Metadata{
			TypeMeta: schema.TypeMeta{Kind: schema.KindGroup, Name: "local_stream"},
			Spec:     localGroup,
		})
		time.Sleep(40 * time.Millisecond)
		require.Equal(t, int32(1), fsCalls.Load())

		// Burst child resource updates on cloud group coalesce and advance revision to 19.
		repo.mu.Lock()
		repo.indexRules["sw_metric"] = []*databasev1.IndexRule{{
			Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "r1", ModRevision: 12},
		}}
		repo.measures["sw_metric"] = []*databasev1.Measure{{
			Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "m1", ModRevision: 19},
		}}
		repo.mu.Unlock()

		svc.OnAddOrUpdate(schema.Metadata{
			TypeMeta: schema.TypeMeta{Kind: schema.KindIndexRule, Group: "sw_metric", Name: "r1"},
		})
		svc.OnAddOrUpdate(schema.Metadata{
			TypeMeta: schema.TypeMeta{Kind: schema.KindMeasure, Group: "sw_metric", Name: "m1"},
		})

		require.Eventually(t, func() bool {
			loaded, loadErr := mirror.LoadGroupSchema(ctx, rfs, "measure", "sw_metric")
			return loadErr == nil && loaded.Revision == 19 && loaded.ResourceCount() == 3
		}, 3*time.Second, 10*time.Millisecond)

		records = sink.matching("CLOUD.SCHEMA-MIRROR")
		require.Len(t, records, 2)
		require.Equal(t, zerolog.InfoLevel, records[1].level)
		require.NotEmpty(t, records[1].fields["op_id"])
		require.Equal(t, "sw_metric", records[1].fields["group"])
		require.Equal(t, float64(19), records[1].fields["revision"])
		require.Equal(t, float64(3), records[1].fields["resources"])
		require.Contains(t, records[1].fields, "duration")
	})

	t.Run("startup_and_event_failures_are_non_fatal_and_emit_error_logs", func(t *testing.T) {
		sink := attachCloudLogSink(t)
		repo := newStubMirrorRepo()
		cloudGroup := makeTestGroup("sw_trace", commonv1.Catalog_CATALOG_TRACE,
			&commonv1.LifecycleStage{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "b-cold"}},
		)
		cloudGroup.Metadata.ModRevision = 4
		repo.groups["sw_trace"] = cloudGroup

		svc := NewSchemaMirrorService(repo)
		svc.debounceDelay = 5 * time.Millisecond
		svc.fsFactory = func(_ context.Context, _ *commonv1.CloudStorage, _ string, _ bool) (remote.FS, error) {
			return nil, errors.New("s3 unreachable")
		}
		t.Cleanup(svc.GracefulStop)

		// Startup must not crash when S3 is unreachable.
		require.NoError(t, svc.PreRun(ctx))

		records := sink.matching("CLOUD.SCHEMA-MIRROR")
		require.Len(t, records, 1)
		require.Equal(t, zerolog.ErrorLevel, records[0].level)
		require.NotEmpty(t, records[0].fields["op_id"])
		require.Equal(t, "sw_trace", records[0].fields["group"])
		require.Contains(t, records[0].fields, "duration")
		require.Contains(t, records[0].fields, "error")

		// Non-blocking watch callback when S3 blocks on upload.
		gate := make(chan struct{})
		blockedFS := newMirrorMemFS()
		blockedFS.uploadErr = errors.New("upload timeout")
		svc.fsFactory = func(_ context.Context, _ *commonv1.CloudStorage, _ string, _ bool) (remote.FS, error) {
			<-gate
			return blockedFS, nil
		}
		start := time.Now()
		svc.OnAddOrUpdate(schema.Metadata{
			TypeMeta: schema.TypeMeta{Kind: schema.KindTrace, Group: "sw_trace", Name: "t1"},
		})
		require.Less(t, time.Since(start), 50*time.Millisecond)
		close(gate)

		require.Eventually(t, func() bool {
			return len(sink.matching("CLOUD.SCHEMA-MIRROR")) == 2
		}, 3*time.Second, 10*time.Millisecond)
		records = sink.matching("CLOUD.SCHEMA-MIRROR")
		require.Equal(t, zerolog.ErrorLevel, records[1].level)
		require.Equal(t, "sw_trace", records[1].fields["group"])
		require.NotEmpty(t, records[1].fields["op_id"])
		require.Contains(t, records[1].fields, "duration")
		require.Contains(t, records[1].fields, "error")
	})
}

func TestSchemaMirrorFlagSharingNoCollision(t *testing.T) {
	// Standalone pattern: ProbeService owns --s3-endpoint and --s3-use-path-style;
	// SchemaMirrorService omits duplicate flags and reads live values via getters.
	probeSvc := NewProbeService(queue.Local())
	mirrorSvc := NewSchemaMirrorService(
		newStubMirrorRepo(),
		WithS3FlagGetters(probeSvc.S3Endpoint, probeSvc.S3UsePathStyle),
	)
	require.Nil(t, mirrorSvc.FlagSet())

	grp := run.NewGroup("standalone-test")
	grp.Register(probeSvc, mirrorSvc)
	fs := grp.RegisterFlags()
	require.NoError(t, fs.Parse([]string{
		"--s3-endpoint=http://127.0.0.1:9000",
		"--s3-use-path-style=true",
	}))
	require.NoError(t, probeSvc.Validate())
	require.NoError(t, mirrorSvc.Validate())

	endpoint, pathStyle := mirrorSvc.resolvedS3Config()
	require.Equal(t, "http://127.0.0.1:9000", endpoint)
	require.True(t, pathStyle)

	// Liaison pattern: SchemaMirrorService owns --s3-endpoint and --s3-use-path-style directly.
	liaisonMirror := NewSchemaMirrorService(newStubMirrorRepo())
	require.NotNil(t, liaisonMirror.FlagSet())
	require.NoError(t, liaisonMirror.FlagSet().Parse([]string{
		"--s3-endpoint=http://minio.local:9000",
		"--s3-use-path-style=true",
	}))
	endpoint, pathStyle = liaisonMirror.resolvedS3Config()
	require.Equal(t, "http://minio.local:9000", endpoint)
	require.True(t, pathStyle)
}
