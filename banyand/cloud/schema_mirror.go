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
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/metadata"
	"github.com/apache/skywalking-banyandb/banyand/metadata/schema"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	remoteaws "github.com/apache/skywalking-banyandb/pkg/fs/remote/aws"
	remoteconfig "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/run"
	"github.com/apache/skywalking-banyandb/pkg/schema/mirror"
)

const (
	defaultMirrorDebounce = 20 * time.Millisecond
	defaultMirrorTimeout  = 15 * time.Second
)

// CollectGroupSchemaSnapshot gathers group and all child schemas for a cloud-backed group
// and returns a deterministic mirror.Snapshot, or (nil, nil) if the group does not exist
// or has no LifecycleStage with CloudStorage configured.
func CollectGroupSchemaSnapshot(ctx context.Context, repo metadata.Repo, groupName string) (*mirror.Snapshot, error) {
	if repo == nil {
		return nil, fmt.Errorf("metadata repo is nil")
	}
	if groupName == "" {
		return nil, fmt.Errorf("group name is required")
	}
	groupReg := repo.GroupRegistry()
	if groupReg == nil {
		return nil, fmt.Errorf("group registry is nil")
	}
	group, err := groupReg.GetGroup(ctx, groupName)
	if err != nil {
		if isSchemaNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("get group %q: %w", groupName, err)
	}
	return collectGroupSchemaSnapshot(ctx, repo, group)
}

// SyncGroupSchemaSnapshot collects the complete schema snapshot for group and mirrors
// it into rfs when group has at least one cloud-backed lifecycle stage.
func SyncGroupSchemaSnapshot(ctx context.Context, repo metadata.Repo, group *commonv1.Group, rfs remote.FS) (*mirror.Snapshot, bool, error) {
	if repo == nil {
		return nil, false, fmt.Errorf("metadata repo is nil")
	}
	if rfs == nil {
		return nil, false, fmt.Errorf("remote filesystem is nil")
	}
	snap, err := collectGroupSchemaSnapshot(ctx, repo, group)
	if err != nil || snap == nil {
		return nil, false, err
	}
	uploaded, err := mirror.SyncGroupSchema(ctx, rfs, snap)
	if err != nil {
		return snap, false, err
	}
	return snap, uploaded, nil
}

func collectGroupSchemaSnapshot(ctx context.Context, repo metadata.Repo, group *commonv1.Group) (*mirror.Snapshot, error) {
	if group == nil || group.GetMetadata().GetName() == "" {
		return nil, fmt.Errorf("group metadata is required")
	}
	if !hasCloudStorageStage(group) {
		return nil, nil
	}
	groupName := group.GetMetadata().GetName()
	opt := schema.ListOpt{Group: groupName}
	res := mirror.Resources{Group: group}
	var err error

	if reg := repo.IndexRuleRegistry(); reg != nil {
		if res.IndexRules, err = reg.ListIndexRule(ctx, opt); err != nil {
			return nil, fmt.Errorf("list index rules for group %q: %w", groupName, err)
		}
	}
	if reg := repo.IndexRuleBindingRegistry(); reg != nil {
		if res.IndexRuleBindings, err = reg.ListIndexRuleBinding(ctx, opt); err != nil {
			return nil, fmt.Errorf("list index rule bindings for group %q: %w", groupName, err)
		}
	}
	if reg := repo.TopNAggregationRegistry(); reg != nil {
		if res.TopNAggregations, err = reg.ListTopNAggregation(ctx, opt); err != nil {
			return nil, fmt.Errorf("list top-n aggregations for group %q: %w", groupName, err)
		}
	}

	switch group.GetCatalog() {
	case commonv1.Catalog_CATALOG_MEASURE:
		if reg := repo.MeasureRegistry(); reg != nil {
			if res.Measures, err = reg.ListMeasure(ctx, opt); err != nil {
				return nil, fmt.Errorf("list measures for group %q: %w", groupName, err)
			}
		}
	case commonv1.Catalog_CATALOG_STREAM:
		if reg := repo.StreamRegistry(); reg != nil {
			if res.Streams, err = reg.ListStream(ctx, opt); err != nil {
				return nil, fmt.Errorf("list streams for group %q: %w", groupName, err)
			}
		}
	case commonv1.Catalog_CATALOG_TRACE:
		if reg := repo.TraceRegistry(); reg != nil {
			if res.Traces, err = reg.ListTrace(ctx, opt); err != nil {
				return nil, fmt.Errorf("list traces for group %q: %w", groupName, err)
			}
		}
	}

	return mirror.MarshalSnapshot(res, time.Now())
}

func hasCloudStorageStage(group *commonv1.Group) bool {
	return len(uniqueCloudStorages(group)) > 0
}

func uniqueCloudStorages(group *commonv1.Group) []*commonv1.CloudStorage {
	if group == nil {
		return nil
	}
	type targetKey struct {
		provider string
		target   string
		prefix   string
		identity string
	}
	seen := make(map[targetKey]struct{})
	var out []*commonv1.CloudStorage
	for _, st := range group.GetResourceOpts().GetStages() {
		cs := st.GetCloudStorage()
		if cs == nil {
			continue
		}
		k := targetKey{
			provider: strings.ToLower(cs.GetProvider()),
			target:   strings.Trim(cs.GetTarget(), "/"),
			prefix:   strings.Trim(cs.GetPrefix(), "/"),
			identity: cs.GetIdentity(),
		}
		if _, exists := seen[k]; exists {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, cs)
	}
	return out
}

func isSchemaNotFound(err error) bool {
	if errors.Is(err, schema.ErrGRPCResourceNotFound) {
		return true
	}
	return status.Code(err) == codes.NotFound
}

func snapshotResourceCount(snap *mirror.Snapshot) int {
	if snap == nil {
		return 0
	}
	count := len(snap.IndexRules) + len(snap.Measures) + len(snap.Streams) +
		len(snap.Traces) + len(snap.IndexRuleBindings) + len(snap.TopNAggregations)
	if len(snap.Group) > 0 {
		count++
	}
	return count
}

type mirrorFSFactory func(ctx context.Context, cs *commonv1.CloudStorage, endpoint string, usePathStyle bool) (remote.FS, error)

// SchemaMirrorOption configures a SchemaMirrorService instance.
type SchemaMirrorOption func(*SchemaMirrorService)

// WithS3FlagGetters supplies live S3 endpoint and path-style getters from another
// service (such as ProbeService on standalone nodes) so SchemaMirrorService omits
// duplicate --s3-endpoint and --s3-use-path-style flags.
func WithS3FlagGetters(endpointFn func() string, pathStyleFn func() bool) SchemaMirrorOption {
	return func(s *SchemaMirrorService) {
		s.s3EndpointFn = endpointFn
		s.s3PathStyleFn = pathStyleFn
	}
}

type groupMirrorState struct {
	timer   *time.Timer
	running bool
	pending bool
}

// SchemaMirrorService subscribes to metadata schema mutations and asynchronously mirrors
// cloud-backed group schemas to remote storage as immutable snapshots.
type SchemaMirrorService struct {
	meta           metadata.Repo
	l              *logger.Logger
	s3EndpointFn   func() string
	s3PathStyleFn  func() bool
	fsFactory      mirrorFSFactory
	workerCtx      context.Context
	workerCancel   context.CancelFunc
	stopCh         chan struct{}
	groupStates    map[string]*groupMirrorState
	s3Endpoint     string
	debounceDelay  time.Duration
	syncTimeout    time.Duration
	wg             sync.WaitGroup
	stopOnce       sync.Once
	mu             sync.Mutex
	s3UsePathStyle bool
	stopped        bool
}

// NewSchemaMirrorService creates a SchemaMirrorService backed by meta.
func NewSchemaMirrorService(meta metadata.Repo, opts ...SchemaMirrorOption) *SchemaMirrorService {
	svc := &SchemaMirrorService{
		meta:          meta,
		fsFactory:     openMirrorRemoteFS,
		groupStates:   make(map[string]*groupMirrorState),
		stopCh:        make(chan struct{}),
		debounceDelay: defaultMirrorDebounce,
		syncTimeout:   defaultMirrorTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(svc)
		}
	}
	return svc
}

// Name returns the service identifier for run.Group registration.
func (*SchemaMirrorService) Name() string {
	return "cloud-schema-mirror"
}

// FlagSet returns S3 endpoint flags when no external getters are wired; otherwise returns nil
// to avoid duplicate flag registration alongside ProbeService.
func (s *SchemaMirrorService) FlagSet() *run.FlagSet {
	if s.s3EndpointFn != nil || s.s3PathStyleFn != nil {
		return nil
	}
	fs := run.NewFlagSet("cloud-schema-mirror")
	fs.StringVar(&s.s3Endpoint, "s3-endpoint", "", "custom S3 endpoint URL for cloud storage stages (e.g. MinIO/Ceph)")
	fs.BoolVar(&s.s3UsePathStyle, "s3-use-path-style", false, "use path-style S3 addressing for cloud storage stages")
	return fs
}

// Validate validates flag configuration.
func (*SchemaMirrorService) Validate() error {
	return nil
}

// PreRun registers the metadata event handler and performs a best-effort initial mirror
// of all cloud-backed groups without failing server startup if remote storage is unreachable.
func (s *SchemaMirrorService) PreRun(ctx context.Context) error {
	if s.meta == nil {
		return fmt.Errorf("cloud schema mirror metadata repo is nil")
	}
	s.l = logger.GetLogger("cloud", "schema-mirror")
	s.initWorkerLifecycle()

	kinds := schema.KindGroup |
		schema.KindMeasure |
		schema.KindStream |
		schema.KindTrace |
		schema.KindIndexRule |
		schema.KindIndexRuleBinding |
		schema.KindTopNAggregation
	s.meta.RegisterHandler(s.Name(), kinds, s)

	groupReg := s.meta.GroupRegistry()
	if groupReg == nil {
		return nil
	}
	groups, err := groupReg.ListGroup(ctx)
	if err != nil {
		s.logger().Error().
			Str("op_id", uuid.NewString()).
			Err(err).
			Msg("failed to list groups during schema mirror startup")
		return nil
	}
	for _, group := range groups {
		if !hasCloudStorageStage(group) {
			continue
		}
		syncCtx, cancel := context.WithTimeout(ctx, s.syncTimeout)
		s.syncGroup(syncCtx, group)
		cancel()
	}
	return nil
}

// Serve implements run.Service and blocks until GracefulStop is called.
func (s *SchemaMirrorService) Serve() run.StopNotify {
	s.initWorkerLifecycle()
	return s.stopCh
}

// GracefulStop cancels in-flight async mirrors, drains pending goroutines, and closes StopNotify.
func (s *SchemaMirrorService) GracefulStop() {
	s.mu.Lock()
	s.stopped = true
	for _, st := range s.groupStates {
		if st.timer != nil {
			st.timer.Stop()
			st.timer = nil
		}
		st.pending = false
	}
	cancel := s.workerCancel
	s.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	s.wg.Wait()
	s.stopOnce.Do(func() {
		if s.stopCh != nil {
			close(s.stopCh)
		}
	})
}

// OnInit satisfies schema.EventHandler.
func (*SchemaMirrorService) OnInit([]schema.Kind) (bool, []int64) {
	return false, nil
}

// OnAddOrUpdate schedules an asynchronous, per-group serialized schema mirror.
func (s *SchemaMirrorService) OnAddOrUpdate(md schema.Metadata) {
	groupName := resolveGroupName(md)
	if groupName == "" {
		return
	}
	s.enqueueGroupSync(groupName)
}

// OnDelete satisfies schema.EventHandler. Deleted resources are not removed from
// immutable DR schema history in remote storage.
func (*SchemaMirrorService) OnDelete(schema.Metadata) {}

func (s *SchemaMirrorService) initWorkerLifecycle() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopCh == nil {
		s.stopCh = make(chan struct{})
	}
	if s.workerCtx == nil {
		s.workerCtx, s.workerCancel = context.WithCancel(context.Background())
	}
}

func (s *SchemaMirrorService) logger() *logger.Logger {
	if s.l != nil {
		return s.l
	}
	return logger.GetLogger("cloud", "schema-mirror")
}

func (s *SchemaMirrorService) resolvedS3Config() (string, bool) {
	endpoint := s.s3Endpoint
	if s.s3EndpointFn != nil {
		endpoint = s.s3EndpointFn()
	}
	usePathStyle := s.s3UsePathStyle
	if s.s3PathStyleFn != nil {
		usePathStyle = s.s3PathStyleFn()
	}
	return endpoint, usePathStyle
}

func (s *SchemaMirrorService) enqueueGroupSync(groupName string) {
	s.initWorkerLifecycle()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return
	}
	st, ok := s.groupStates[groupName]
	if !ok {
		st = &groupMirrorState{}
		s.groupStates[groupName] = st
	}
	st.pending = true
	if st.running {
		return
	}
	if st.timer != nil {
		st.timer.Reset(s.debounceDelay)
		return
	}
	st.timer = time.AfterFunc(s.debounceDelay, func() {
		s.runGroupSync(groupName)
	})
}

func (s *SchemaMirrorService) runGroupSync(groupName string) {
	s.mu.Lock()
	if s.stopped {
		s.mu.Unlock()
		return
	}
	st := s.groupStates[groupName]
	if st == nil || st.running || !st.pending {
		s.mu.Unlock()
		return
	}
	st.running = true
	st.pending = false
	st.timer = nil
	workerCtx := s.workerCtx
	s.wg.Add(1)
	s.mu.Unlock()

	defer s.wg.Done()
	for {
		syncCtx, cancel := context.WithTimeout(workerCtx, s.syncTimeout)
		s.syncGroupByName(syncCtx, groupName)
		cancel()

		s.mu.Lock()
		if s.stopped || !st.pending {
			st.running = false
			s.mu.Unlock()
			return
		}
		st.pending = false
		s.mu.Unlock()
	}
}

func (s *SchemaMirrorService) syncGroupByName(ctx context.Context, groupName string) {
	if s.meta == nil || groupName == "" {
		return
	}
	groupReg := s.meta.GroupRegistry()
	if groupReg == nil {
		return
	}
	opID := uuid.NewString()
	start := time.Now()
	group, err := groupReg.GetGroup(ctx, groupName)
	if err != nil {
		if isSchemaNotFound(err) {
			return
		}
		s.logger().Error().
			Str("op_id", opID).
			Str("group", groupName).
			Dur("duration", time.Since(start)).
			Err(err).
			Msg("failed to mirror group schema snapshot to cloud")
		return
	}
	s.syncGroup(ctx, group)
}

func (s *SchemaMirrorService) syncGroup(ctx context.Context, group *commonv1.Group) {
	if group == nil || group.GetMetadata().GetName() == "" {
		return
	}
	storages := uniqueCloudStorages(group)
	if len(storages) == 0 {
		return
	}
	groupName := group.GetMetadata().GetName()
	endpoint, usePathStyle := s.resolvedS3Config()

	for _, cs := range storages {
		opID := uuid.NewString()
		start := time.Now()

		rfs, err := s.fsFactory(ctx, cs, endpoint, usePathStyle)
		if err != nil {
			s.logger().Error().
				Str("op_id", opID).
				Str("group", groupName).
				Dur("duration", time.Since(start)).
				Err(err).
				Msg("failed to mirror group schema snapshot to cloud")
			continue
		}

		snap, uploaded, syncErr := SyncGroupSchemaSnapshot(ctx, s.meta, group, rfs)
		_ = rfs.Close()
		if syncErr != nil {
			s.logger().Error().
				Str("op_id", opID).
				Str("group", groupName).
				Dur("duration", time.Since(start)).
				Err(syncErr).
				Msg("failed to mirror group schema snapshot to cloud")
			continue
		}
		if uploaded && snap != nil {
			s.logger().Info().
				Str("op_id", opID).
				Str("group", groupName).
				Int64("revision", snap.Revision).
				Int("resources", snapshotResourceCount(snap)).
				Dur("duration", time.Since(start)).
				Msg("mirrored group schema snapshot to cloud")
		}
	}
}

func resolveGroupName(md schema.Metadata) string {
	if md.Kind == schema.KindGroup {
		if group, ok := md.Spec.(*commonv1.Group); ok && group != nil && group.GetMetadata().GetName() != "" {
			return group.GetMetadata().GetName()
		}
		return md.Name
	}
	if md.Group != "" {
		return md.Group
	}
	if hm, ok := md.Spec.(schema.HasMetadata); ok && hm.GetMetadata() != nil {
		return hm.GetMetadata().GetGroup()
	}
	return ""
}

func openMirrorRemoteFS(ctx context.Context, cs *commonv1.CloudStorage, endpoint string, usePathStyle bool) (remote.FS, error) {
	if cs == nil {
		return nil, fmt.Errorf("cloud storage config is nil")
	}
	if strings.ToLower(cs.GetProvider()) != "s3" {
		return nil, fmt.Errorf("unsupported cloud storage provider %q", cs.GetProvider())
	}
	s3Path := strings.Trim(cs.GetTarget(), "/")
	if prefix := strings.Trim(cs.GetPrefix(), "/"); prefix != "" {
		s3Path += "/" + prefix
	}
	return remoteaws.NewFSWithContext(ctx, s3Path, &remoteconfig.FsConfig{
		Provider: "s3",
		S3: &remoteconfig.S3Config{
			Endpoint:     endpoint,
			Identity:     cs.GetIdentity(),
			UsePathStyle: usePathStyle,
		},
	})
}
