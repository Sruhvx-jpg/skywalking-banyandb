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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/spf13/cobra"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/schema/mirror"
)

func setRestoreAWSEnv(t *testing.T) {
	t.Helper()
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "test-ak")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test-sk")
}

func runRestoreCLI(t *testing.T, args ...string) (string, error) {
	t.Helper()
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

type fakeS3Store struct {
	mu      sync.RWMutex
	objects map[string][]byte
	server  *httptest.Server
}

func newFakeS3Store(t *testing.T) *fakeS3Store {
	t.Helper()
	s := &fakeS3Store{
		objects: make(map[string][]byte),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.serveHTTP))
	t.Cleanup(s.server.Close)
	return s
}

func (s *fakeS3Store) put(bucket, key string, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[bucket+"/"+strings.TrimLeft(key, "/")] = append([]byte(nil), data...)
}

func (s *fakeS3Store) serveHTTP(w http.ResponseWriter, r *http.Request) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	parts := strings.SplitN(path, "/", 2)
	bucket := parts[0]
	key := ""
	if len(parts) > 1 {
		key = parts[1]
	}

	s.mu.RLock()
	defer s.mu.RUnlock()

	if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
		prefix := r.URL.Query().Get("prefix")
		var keys []string
		bucketPrefix := bucket + "/"
		for fullKey := range s.objects {
			if !strings.HasPrefix(fullKey, bucketPrefix) {
				continue
			}
			objKey := strings.TrimPrefix(fullKey, bucketPrefix)
			if prefix == "" || strings.HasPrefix(objKey, prefix) {
				keys = append(keys, objKey)
			}
		}
		sort.Strings(keys)
		var contents strings.Builder
		for _, k := range keys {
			_, _ = fmt.Fprintf(&contents, "<Contents><Key>%s</Key><Size>%d</Size></Contents>", k, len(s.objects[bucketPrefix+k]))
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>%s</Name><IsTruncated>false</IsTruncated>%s</ListBucketResult>`, bucket, contents.String())
		return
	}

	if r.Method == http.MethodGet && key != "" {
		data, ok := s.objects[bucket+"/"+key]
		if !ok {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>Not Found</Message></Error>`)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(data)
		return
	}

	w.WriteHeader(http.StatusMethodNotAllowed)
}

type recordedGatewayReq struct {
	Method string
	Path   string
	Body   string
}

type mockGateway struct {
	mu               sync.Mutex
	server           *httptest.Server
	requests         []recordedGatewayReq
	groups           map[string]*commonv1.Group
	indexRules       map[string]*databasev1.IndexRule
	measures         map[string]*databasev1.Measure
	streams          map[string]*databasev1.Stream
	traces           map[string]*databasev1.Trace
	topNAggs         map[string]*databasev1.TopNAggregation
	indexRuleBinding map[string]*databasev1.IndexRuleBinding
	failPost         bool
}

func newMockGateway(t *testing.T) *mockGateway {
	t.Helper()
	gw := &mockGateway{
		groups:           make(map[string]*commonv1.Group),
		indexRules:       make(map[string]*databasev1.IndexRule),
		measures:         make(map[string]*databasev1.Measure),
		streams:          make(map[string]*databasev1.Stream),
		traces:           make(map[string]*databasev1.Trace),
		topNAggs:         make(map[string]*databasev1.TopNAggregation),
		indexRuleBinding: make(map[string]*databasev1.IndexRuleBinding),
	}
	gw.server = httptest.NewServer(http.HandlerFunc(gw.serveHTTP))
	t.Cleanup(gw.server.Close)
	return gw
}

func (g *mockGateway) resetRequests() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requests = nil
}

func (g *mockGateway) snapshotRequests() []recordedGatewayReq {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]recordedGatewayReq(nil), g.requests...)
}

func writeGatewayStatus(w http.ResponseWriter, httpCode int, grpcCode int32, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(httpCode)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"code":    grpcCode,
		"message": msg,
	})
}

func writeGatewayProto(w http.ResponseWriter, msg proto.Message) {
	raw, err := protojson.MarshalOptions{UseProtoNames: false}.Marshal(msg)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}

func (g *mockGateway) serveHTTP(w http.ResponseWriter, r *http.Request) {
	bodyBytes, _ := io.ReadAll(r.Body)

	g.mu.Lock()
	defer g.mu.Unlock()

	g.requests = append(g.requests, recordedGatewayReq{
		Method: r.Method,
		Path:   r.URL.Path,
		Body:   string(bodyBytes),
	})

	if g.failPost && r.Method == http.MethodPost {
		writeGatewayStatus(w, http.StatusInternalServerError, 13, "injected post failure")
		return
	}

	path := r.URL.Path
	switch {
	case path == "/api/v1/group/schema" && r.Method == http.MethodPost:
		var req databasev1.GroupRegistryServiceCreateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetGroup() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid group create")
			return
		}
		name := req.GetGroup().GetMetadata().GetName()
		if _, exists := g.groups[name]; exists {
			writeGatewayStatus(w, http.StatusConflict, 6, "already exists")
			return
		}
		stored := proto.Clone(req.GetGroup()).(*commonv1.Group)
		stored.Metadata.ModRevision = 100
		stored.Metadata.CreateRevision = 100
		stored.UpdatedAt = timestamppb.Now()
		g.groups[name] = stored
		writeGatewayProto(w, &databasev1.GroupRegistryServiceCreateResponse{})

	case strings.HasPrefix(path, "/api/v1/group/schema/") && r.Method == http.MethodGet:
		name := strings.TrimPrefix(path, "/api/v1/group/schema/")
		grp, exists := g.groups[name]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		writeGatewayProto(w, &databasev1.GroupRegistryServiceGetResponse{Group: grp})

	case strings.HasPrefix(path, "/api/v1/group/schema/") && r.Method == http.MethodPut:
		name := strings.TrimPrefix(path, "/api/v1/group/schema/")
		var req databasev1.GroupRegistryServiceUpdateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetGroup() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid group update")
			return
		}
		prev, exists := g.groups[name]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		if proto.Equal(prev.GetResourceOpts(), req.GetGroup().GetResourceOpts()) {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "unexpected PUT for unchanged group")
			return
		}
		stored := proto.Clone(req.GetGroup()).(*commonv1.Group)
		stored.Metadata.ModRevision = 101
		g.groups[name] = stored
		writeGatewayProto(w, &databasev1.GroupRegistryServiceUpdateResponse{})

	case path == indexRuleSchemaPath && r.Method == http.MethodPost:
		var req databasev1.IndexRuleRegistryServiceCreateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetIndexRule() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid index_rule")
			return
		}
		key := req.GetIndexRule().GetMetadata().GetGroup() + "/" + req.GetIndexRule().GetMetadata().GetName()
		if _, exists := g.indexRules[key]; exists {
			writeGatewayStatus(w, http.StatusConflict, 6, "already exists")
			return
		}
		stored := proto.Clone(req.GetIndexRule()).(*databasev1.IndexRule)
		if stored.Metadata.Id == 0 {
			stored.Metadata.Id = 42
		}
		stored.Metadata.ModRevision = 100
		stored.UpdatedAt = timestamppb.Now()
		g.indexRules[key] = stored
		writeGatewayProto(w, &databasev1.IndexRuleRegistryServiceCreateResponse{ModRevision: 100})

	case strings.HasPrefix(path, indexRuleSchemaPath+"/") && r.Method == http.MethodGet:
		key := strings.TrimPrefix(path, indexRuleSchemaPath+"/")
		item, exists := g.indexRules[key]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		writeGatewayProto(w, &databasev1.IndexRuleRegistryServiceGetResponse{IndexRule: item})

	case strings.HasPrefix(path, indexRuleSchemaPath+"/") && r.Method == http.MethodPut:
		key := strings.TrimPrefix(path, indexRuleSchemaPath+"/")
		var req databasev1.IndexRuleRegistryServiceUpdateRequest
		_ = protojson.Unmarshal(bodyBytes, &req)
		g.indexRules[key] = proto.Clone(req.GetIndexRule()).(*databasev1.IndexRule)
		writeGatewayProto(w, &databasev1.IndexRuleRegistryServiceUpdateResponse{ModRevision: 101})

	case path == measureSchemaPath && r.Method == http.MethodPost:
		var req databasev1.MeasureRegistryServiceCreateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetMeasure() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid measure")
			return
		}
		key := req.GetMeasure().GetMetadata().GetGroup() + "/" + req.GetMeasure().GetMetadata().GetName()
		if _, exists := g.measures[key]; exists {
			writeGatewayStatus(w, http.StatusConflict, 6, "already exists")
			return
		}
		stored := proto.Clone(req.GetMeasure()).(*databasev1.Measure)
		stored.Metadata.ModRevision = 100
		stored.UpdatedAt = timestamppb.Now()
		g.measures[key] = stored
		writeGatewayProto(w, &databasev1.MeasureRegistryServiceCreateResponse{ModRevision: 100})

	case strings.HasPrefix(path, measureSchemaPath+"/") && r.Method == http.MethodGet:
		key := strings.TrimPrefix(path, measureSchemaPath+"/")
		item, exists := g.measures[key]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		writeGatewayProto(w, &databasev1.MeasureRegistryServiceGetResponse{Measure: item})

	case strings.HasPrefix(path, measureSchemaPath+"/") && r.Method == http.MethodPut:
		key := strings.TrimPrefix(path, measureSchemaPath+"/")
		var req databasev1.MeasureRegistryServiceUpdateRequest
		_ = protojson.Unmarshal(bodyBytes, &req)
		g.measures[key] = proto.Clone(req.GetMeasure()).(*databasev1.Measure)
		writeGatewayProto(w, &databasev1.MeasureRegistryServiceUpdateResponse{ModRevision: 101})

	case path == streamSchemaPath && r.Method == http.MethodPost:
		var req databasev1.StreamRegistryServiceCreateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetStream() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid stream")
			return
		}
		key := req.GetStream().GetMetadata().GetGroup() + "/" + req.GetStream().GetMetadata().GetName()
		if _, exists := g.streams[key]; exists {
			writeGatewayStatus(w, http.StatusConflict, 6, "already exists")
			return
		}
		stored := proto.Clone(req.GetStream()).(*databasev1.Stream)
		stored.Metadata.ModRevision = 100
		g.streams[key] = stored
		writeGatewayProto(w, &databasev1.StreamRegistryServiceCreateResponse{ModRevision: 100})

	case strings.HasPrefix(path, streamSchemaPath+"/") && r.Method == http.MethodGet:
		key := strings.TrimPrefix(path, streamSchemaPath+"/")
		item, exists := g.streams[key]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		writeGatewayProto(w, &databasev1.StreamRegistryServiceGetResponse{Stream: item})

	case strings.HasPrefix(path, streamSchemaPath+"/") && r.Method == http.MethodPut:
		key := strings.TrimPrefix(path, streamSchemaPath+"/")
		var req databasev1.StreamRegistryServiceUpdateRequest
		_ = protojson.Unmarshal(bodyBytes, &req)
		g.streams[key] = proto.Clone(req.GetStream()).(*databasev1.Stream)
		writeGatewayProto(w, &databasev1.StreamRegistryServiceUpdateResponse{ModRevision: 101})

	case path == traceSchemaPath && r.Method == http.MethodPost:
		var req databasev1.TraceRegistryServiceCreateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetTrace() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid trace")
			return
		}
		key := req.GetTrace().GetMetadata().GetGroup() + "/" + req.GetTrace().GetMetadata().GetName()
		if _, exists := g.traces[key]; exists {
			writeGatewayStatus(w, http.StatusConflict, 6, "already exists")
			return
		}
		stored := proto.Clone(req.GetTrace()).(*databasev1.Trace)
		stored.Metadata.ModRevision = 100
		g.traces[key] = stored
		writeGatewayProto(w, &databasev1.TraceRegistryServiceCreateResponse{ModRevision: 100})

	case strings.HasPrefix(path, traceSchemaPath+"/") && r.Method == http.MethodGet:
		key := strings.TrimPrefix(path, traceSchemaPath+"/")
		item, exists := g.traces[key]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		writeGatewayProto(w, &databasev1.TraceRegistryServiceGetResponse{Trace: item})

	case strings.HasPrefix(path, traceSchemaPath+"/") && r.Method == http.MethodPut:
		key := strings.TrimPrefix(path, traceSchemaPath+"/")
		var req databasev1.TraceRegistryServiceUpdateRequest
		_ = protojson.Unmarshal(bodyBytes, &req)
		g.traces[key] = proto.Clone(req.GetTrace()).(*databasev1.Trace)
		writeGatewayProto(w, &databasev1.TraceRegistryServiceUpdateResponse{ModRevision: 101})

	case path == topnSchemaPath && r.Method == http.MethodPost:
		var req databasev1.TopNAggregationRegistryServiceCreateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetTopNAggregation() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid topn")
			return
		}
		key := req.GetTopNAggregation().GetMetadata().GetGroup() + "/" + req.GetTopNAggregation().GetMetadata().GetName()
		if _, exists := g.topNAggs[key]; exists {
			writeGatewayStatus(w, http.StatusConflict, 6, "already exists")
			return
		}
		stored := proto.Clone(req.GetTopNAggregation()).(*databasev1.TopNAggregation)
		stored.Metadata.ModRevision = 100
		g.topNAggs[key] = stored
		writeGatewayProto(w, &databasev1.TopNAggregationRegistryServiceCreateResponse{ModRevision: 100})

	case strings.HasPrefix(path, topnSchemaPath+"/") && r.Method == http.MethodGet:
		key := strings.TrimPrefix(path, topnSchemaPath+"/")
		item, exists := g.topNAggs[key]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		writeGatewayProto(w, &databasev1.TopNAggregationRegistryServiceGetResponse{TopNAggregation: item})

	case strings.HasPrefix(path, topnSchemaPath+"/") && r.Method == http.MethodPut:
		key := strings.TrimPrefix(path, topnSchemaPath+"/")
		var req databasev1.TopNAggregationRegistryServiceUpdateRequest
		_ = protojson.Unmarshal(bodyBytes, &req)
		g.topNAggs[key] = proto.Clone(req.GetTopNAggregation()).(*databasev1.TopNAggregation)
		writeGatewayProto(w, &databasev1.TopNAggregationRegistryServiceUpdateResponse{ModRevision: 101})

	case path == indexRuleBindingSchemaPath && r.Method == http.MethodPost:
		var req databasev1.IndexRuleBindingRegistryServiceCreateRequest
		if err := protojson.Unmarshal(bodyBytes, &req); err != nil || req.GetIndexRuleBinding() == nil {
			writeGatewayStatus(w, http.StatusBadRequest, 3, "invalid index_rule_binding")
			return
		}
		key := req.GetIndexRuleBinding().GetMetadata().GetGroup() + "/" + req.GetIndexRuleBinding().GetMetadata().GetName()
		if _, exists := g.indexRuleBinding[key]; exists {
			writeGatewayStatus(w, http.StatusConflict, 6, "already exists")
			return
		}
		stored := proto.Clone(req.GetIndexRuleBinding()).(*databasev1.IndexRuleBinding)
		stored.Metadata.ModRevision = 100
		g.indexRuleBinding[key] = stored
		writeGatewayProto(w, &databasev1.IndexRuleBindingRegistryServiceCreateResponse{ModRevision: 100})

	case strings.HasPrefix(path, indexRuleBindingSchemaPath+"/") && r.Method == http.MethodGet:
		key := strings.TrimPrefix(path, indexRuleBindingSchemaPath+"/")
		item, exists := g.indexRuleBinding[key]
		if !exists {
			writeGatewayStatus(w, http.StatusNotFound, 5, "not found")
			return
		}
		writeGatewayProto(w, &databasev1.IndexRuleBindingRegistryServiceGetResponse{IndexRuleBinding: item})

	case strings.HasPrefix(path, indexRuleBindingSchemaPath+"/") && r.Method == http.MethodPut:
		key := strings.TrimPrefix(path, indexRuleBindingSchemaPath+"/")
		var req databasev1.IndexRuleBindingRegistryServiceUpdateRequest
		_ = protojson.Unmarshal(bodyBytes, &req)
		g.indexRuleBinding[key] = proto.Clone(req.GetIndexRuleBinding()).(*databasev1.IndexRuleBinding)
		writeGatewayProto(w, &databasev1.IndexRuleBindingRegistryServiceUpdateResponse{ModRevision: 101})

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

type restoreLogRecord struct {
	fields map[string]any
	module string
	level  zerolog.Level
}

type restoreLogSink struct {
	mu      sync.Mutex
	records []restoreLogRecord
}

func (s *restoreLogSink) Admit(level zerolog.Level, module string, line []byte) {
	var fields map[string]any
	_ = json.Unmarshal(line, &fields)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = append(s.records, restoreLogRecord{
		level:  level,
		module: module,
		fields: fields,
	})
}

func (s *restoreLogSink) matching(module string) []restoreLogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []restoreLogRecord
	for _, r := range s.records {
		if r.module == module {
			out = append(out, r)
		}
	}
	return out
}

func (s *restoreLogSink) reset() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.records = nil
}

func attachRestoreLogSink(t *testing.T) *restoreLogSink {
	t.Helper()
	sink := &restoreLogSink{}
	detach := logger.AttachNativeSink(sink)
	require.NoError(t, logger.Init(logger.Logging{
		Env:   "prod",
		Level: "info",
		Native: logger.NativeLogging{
			Enabled: true,
			Level:   "info",
			TTLDays: 7,
		},
	}))
	t.Cleanup(func() {
		detach()
		_ = logger.Init(logger.Logging{Env: "prod", Level: "info"})
	})
	return sink
}

func seedMirrorSnapshot(t *testing.T, s3 *fakeS3Store, bucket, prefix string, res mirror.Resources, writeLatest bool) {
	t.Helper()
	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	snap, err := mirror.MarshalSnapshot(res, now)
	require.NoError(t, err)
	snapBytes, err := json.MarshalIndent(snap, "", "  ")
	require.NoError(t, err)

	revKey := mirror.RevisionKey(snap.Catalog, snap.GroupName, snap.Revision)
	if prefix != "" {
		revKey = strings.Trim(prefix, "/") + "/" + revKey
	}
	s3.put(bucket, revKey, snapBytes)

	if writeLatest {
		ptr := mirror.LatestPointer{
			Revision:    snap.Revision,
			SnapshotKey: mirror.RevisionKey(snap.Catalog, snap.GroupName, snap.Revision),
			UpdatedAt:   now,
		}
		ptrBytes, ptrErr := json.MarshalIndent(ptr, "", "  ")
		require.NoError(t, ptrErr)
		latestKey := mirror.LatestKey(snap.Catalog, snap.GroupName)
		if prefix != "" {
			latestKey = strings.Trim(prefix, "/") + "/" + latestKey
		}
		s3.put(bucket, latestKey, ptrBytes)
	}
}

func buildMeasureResources(shardNum uint32, rev int64, interval string) mirror.Resources {
	ts := timestamppb.New(time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC))
	return mirror.Resources{
		Group: &commonv1.Group{
			Metadata: &commonv1.Metadata{
				Name:           "sw_metric",
				CreateRevision: 1,
				ModRevision:    rev,
			},
			Catalog: commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        shardNum,
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7},
				Stages: []*commonv1.LifecycleStage{
					{
						Name:  "cold",
						Close: true,
						CloudStorage: &commonv1.CloudStorage{
							Provider:     "s3",
							Target:       "dr-bucket",
							Prefix:       "cluster-a",
							Identity:     "arn:aws:iam::123456789012:role/banyandb",
							VerifyOnSave: true,
						},
					},
				},
			},
			UpdatedAt: ts,
		},
		IndexRules: []*databasev1.IndexRule{
			{
				Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "service_id_idx", CreateRevision: 2, ModRevision: rev},
				Tags:     []string{"service_id"},
				Type:     databasev1.IndexRule_TYPE_INVERTED,
			},
		},
		Measures: []*databasev1.Measure{
			{
				Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "service_cpm", CreateRevision: 3, ModRevision: rev},
				TagFamilies: []*databasev1.TagFamilySpec{
					{
						Name: "default",
						Tags: []*databasev1.TagSpec{
							{Name: "service_id", Type: databasev1.TagType_TAG_TYPE_STRING},
						},
					},
				},
				Fields: []*databasev1.FieldSpec{
					{Name: "value", FieldType: databasev1.FieldType_FIELD_TYPE_INT, EncodingMethod: databasev1.EncodingMethod_ENCODING_METHOD_GORILLA},
				},
				Entity:    &databasev1.Entity{TagNames: []string{"service_id"}},
				Interval:  interval,
				UpdatedAt: ts,
			},
		},
		TopNAggregations: []*databasev1.TopNAggregation{
			{
				Metadata:       &commonv1.Metadata{Group: "sw_metric", Name: "service_cpm_topn", ModRevision: rev},
				SourceMeasure:  &commonv1.Metadata{Group: "sw_metric", Name: "service_cpm"},
				FieldName:      "value",
				FieldValueSort: modelv1.Sort_SORT_DESC,
				CountersNumber: 100,
			},
		},
		IndexRuleBindings: []*databasev1.IndexRuleBinding{
			{
				Metadata: &commonv1.Metadata{Group: "sw_metric", Name: "service_cpm_binding", ModRevision: rev},
				Rules:    []string{"service_id_idx"},
				Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_MEASURE, Name: "service_cpm"},
				BeginAt:  ts,
				ExpireAt: timestamppb.New(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)),
			},
		},
	}
}

func buildStreamResources(rev int64) mirror.Resources {
	ts := timestamppb.New(time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC))
	return mirror.Resources{
		Group: &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_records", ModRevision: rev},
			Catalog:  commonv1.Catalog_CATALOG_STREAM,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 3},
			},
		},
		IndexRules: []*databasev1.IndexRule{
			{
				Metadata: &commonv1.Metadata{Group: "sw_records", Name: "trace_id_idx", ModRevision: rev},
				Tags:     []string{"trace_id"},
				Type:     databasev1.IndexRule_TYPE_INVERTED,
			},
		},
		Streams: []*databasev1.Stream{
			{
				Metadata: &commonv1.Metadata{Group: "sw_records", Name: "segment_stream", ModRevision: rev},
				TagFamilies: []*databasev1.TagFamilySpec{
					{
						Name: "searchable",
						Tags: []*databasev1.TagSpec{
							{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
						},
					},
				},
				Entity: &databasev1.Entity{TagNames: []string{"trace_id"}},
			},
		},
		IndexRuleBindings: []*databasev1.IndexRuleBinding{
			{
				Metadata: &commonv1.Metadata{Group: "sw_records", Name: "segment_stream_binding", ModRevision: rev},
				Rules:    []string{"trace_id_idx"},
				Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_STREAM, Name: "segment_stream"},
				BeginAt:  ts,
				ExpireAt: timestamppb.New(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)),
			},
		},
	}
}

func buildTraceResources(rev int64) mirror.Resources {
	ts := timestamppb.New(time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC))
	return mirror.Resources{
		Group: &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "sw_trace", ModRevision: rev},
			Catalog:  commonv1.Catalog_CATALOG_TRACE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
				Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 3},
			},
		},
		IndexRules: []*databasev1.IndexRule{
			{
				Metadata: &commonv1.Metadata{Group: "sw_trace", Name: "span_idx", ModRevision: rev},
				Tags:     []string{"trace_id"},
				Type:     databasev1.IndexRule_TYPE_INVERTED,
			},
		},
		Traces: []*databasev1.Trace{
			{
				Metadata: &commonv1.Metadata{Group: "sw_trace", Name: "sw_span", ModRevision: rev},
				Tags: []*databasev1.TraceTagSpec{
					{Name: "trace_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "span_id", Type: databasev1.TagType_TAG_TYPE_STRING},
					{Name: "timestamp", Type: databasev1.TagType_TAG_TYPE_TIMESTAMP},
				},
				TraceIdTagName:   "trace_id",
				SpanIdTagName:    "span_id",
				TimestampTagName: "timestamp",
			},
		},
		IndexRuleBindings: []*databasev1.IndexRuleBinding{
			{
				Metadata: &commonv1.Metadata{Group: "sw_trace", Name: "sw_span_binding", ModRevision: rev},
				Rules:    []string{"span_idx"},
				Subject:  &databasev1.Subject{Catalog: commonv1.Catalog_CATALOG_TRACE, Name: "sw_span"},
				BeginAt:  ts,
				ExpireAt: timestamppb.New(time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)),
			},
		},
	}
}

func TestRestoreFromRemoteValidation(t *testing.T) {
	setRestoreAWSEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	t.Run("target_required", func(t *testing.T) {
		_, err := runRestoreCLI(t, "restore", "from-remote")
		require.ErrorContains(t, err, "--target is required")
		_, statErr := os.Stat(filepath.Join(home, ".bydbctl.yaml"))
		require.True(t, os.IsNotExist(statErr), "restore command must not create ~/.bydbctl.yaml")
	})

	t.Run("unsupported_provider_rejected", func(t *testing.T) {
		_, err := runRestoreCLI(t, "restore", "from-remote", "--provider=gcs", "--target=my-bucket")
		require.ErrorContains(t, err, "unsupported provider")
	})

	t.Run("missing_group_returns_error", func(t *testing.T) {
		s3 := newFakeS3Store(t)
		_, err := runRestoreCLI(t,
			"restore", "from-remote",
			"--target=dr-bucket",
			"--group=nonexistent",
			"--s3-endpoint="+s3.server.URL,
			"--s3-use-path-style",
		)
		require.ErrorContains(t, err, `group "nonexistent" not found`)
	})
}

func TestRestoreFromRemoteEndToEnd(t *testing.T) {
	setRestoreAWSEnv(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	sink := attachRestoreLogSink(t)
	s3 := newFakeS3Store(t)
	gw := newMockGateway(t)

	seedMirrorSnapshot(t, s3, "dr-bucket", "cluster-a", buildMeasureResources(2, 12, "1m"), true)
	seedMirrorSnapshot(t, s3, "dr-bucket", "cluster-a", buildStreamResources(7), true)
	seedMirrorSnapshot(t, s3, "dr-bucket", "cluster-a", buildTraceResources(9), true)

	// 1. First run: full dependency-ordered restore across measure, stream, and trace.
	out, err := runRestoreCLI(t,
		"restore", "from-remote",
		"-a", gw.server.URL,
		"--provider=s3",
		"--target=dr-bucket",
		"--prefix=cluster-a",
		"--s3-endpoint="+s3.server.URL,
		"--s3-use-path-style",
	)
	require.NoError(t, err)

	var res restoreRemoteResult
	require.NoError(t, json.Unmarshal([]byte(out), &res))
	require.False(t, res.DryRun)
	require.Len(t, res.Groups, 3)

	// Verify ~/.bydbctl.yaml was never created.
	_, statErr := os.Stat(filepath.Join(home, ".bydbctl.yaml"))
	require.True(t, os.IsNotExist(statErr))

	// Verify strict dependency order per group: group -> index-rule -> resource -> topn-agg -> index-rule-binding.
	reqs := gw.snapshotRequests()
	var postPaths []string
	for _, r := range reqs {
		require.Equal(t, http.MethodPost, r.Method)
		postPaths = append(postPaths, r.Path)
	}
	require.Equal(t, []string{
		"/api/v1/group/schema",
		"/api/v1/index-rule/schema",
		"/api/v1/measure/schema",
		"/api/v1/topn-agg/schema",
		"/api/v1/index-rule-binding/schema",
		"/api/v1/group/schema",
		"/api/v1/index-rule/schema",
		"/api/v1/stream/schema",
		"/api/v1/index-rule-binding/schema",
		"/api/v1/group/schema",
		"/api/v1/index-rule/schema",
		"/api/v1/trace/schema",
		"/api/v1/index-rule-binding/schema",
	}, postPaths)

	// Verify VerifyOnSave=false and runtime revisions/updated_at stripped on restored Group.
	restoredMetricGroup := gw.groups["sw_metric"]
	require.NotNil(t, restoredMetricGroup)
	require.False(t, restoredMetricGroup.GetResourceOpts().GetStages()[0].GetCloudStorage().GetVerifyOnSave())
	var rawCreate databasev1.GroupRegistryServiceCreateRequest
	require.NoError(t, protojson.Unmarshal([]byte(reqs[0].Body), &rawCreate))
	require.Zero(t, rawCreate.GetGroup().GetMetadata().GetModRevision())
	require.Zero(t, rawCreate.GetGroup().GetMetadata().GetCreateRevision())
	require.Nil(t, rawCreate.GetGroup().GetUpdatedAt())
	require.False(t, rawCreate.GetGroup().GetResourceOpts().GetStages()[0].GetCloudStorage().GetVerifyOnSave())

	// Verify BYDBCTL.RESTORE cruise logs.
	records := sink.matching("BYDBCTL.RESTORE")
	require.Len(t, records, 3)
	for _, rec := range records {
		require.Equal(t, zerolog.InfoLevel, rec.level)
		require.NotEmpty(t, rec.fields["op_id"])
		require.NotEmpty(t, rec.fields["group"])
		require.Contains(t, rec.fields, "revision")
		require.Contains(t, rec.fields, "resources")
		require.Contains(t, rec.fields, "duration")
	}

	// 2. Second run: 409 AlreadyExists idempotency (skips PUT cleanly, zero errors).
	gw.resetRequests()
	sink.reset()
	out2, err := runRestoreCLI(t,
		"restore", "from-remote",
		"-a", gw.server.URL,
		"--target=dr-bucket",
		"--prefix=cluster-a",
		"--s3-endpoint="+s3.server.URL,
		"--s3-use-path-style",
	)
	require.NoError(t, err)
	var res2 restoreRemoteResult
	require.NoError(t, json.Unmarshal([]byte(out2), &res2))
	for _, g := range res2.Groups {
		require.Zero(t, g.Created)
		require.Zero(t, g.Updated)
		require.Equal(t, g.Resources, g.Skipped)
	}
	for _, r := range gw.snapshotRequests() {
		require.NotEqual(t, http.MethodPut, r.Method, "unchanged resources must skip PUT (got PUT %s)", r.Path)
	}

	// 3. Partial restore (--group=sw_metric) with mutable changes updates Group and Measure cleanly.
	gw.resetRequests()
	seedMirrorSnapshot(t, s3, "dr-bucket", "cluster-a", buildMeasureResources(4, 20, "5m"), true)
	out3, err := runRestoreCLI(t,
		"restore", "from-remote",
		"-a", gw.server.URL,
		"--target=dr-bucket",
		"--prefix=cluster-a",
		"--group=sw_metric",
		"--s3-endpoint="+s3.server.URL,
		"--s3-use-path-style",
	)
	require.NoError(t, err)
	var res3 restoreRemoteResult
	require.NoError(t, json.Unmarshal([]byte(out3), &res3))
	require.Len(t, res3.Groups, 1)
	require.Equal(t, "sw_metric", res3.Groups[0].Group)
	require.Equal(t, 2, res3.Groups[0].Updated)
	require.Equal(t, 3, res3.Groups[0].Skipped)
	require.Equal(t, uint32(4), gw.groups["sw_metric"].GetResourceOpts().GetShardNum())
	require.Equal(t, "5m", gw.measures["sw_metric/service_cpm"].GetInterval())

	// 4. Dry-run performs zero HTTP calls to BanyanDB.
	gw.resetRequests()
	dryOut, err := runRestoreCLI(t,
		"restore", "from-remote",
		"-a", gw.server.URL,
		"--target=dr-bucket",
		"--prefix=cluster-a",
		"--dry-run",
		"--s3-endpoint="+s3.server.URL,
		"--s3-use-path-style",
	)
	require.NoError(t, err)
	var dryRes restoreRemoteResult
	require.NoError(t, json.Unmarshal([]byte(dryOut), &dryRes))
	require.True(t, dryRes.DryRun)
	require.Len(t, dryRes.Groups, 3)
	require.Empty(t, gw.snapshotRequests())

	// 5. Corrupted latest.json + corrupted rev-99.json falls back to highest valid rev-*.json.
	s3Fallback := newFakeS3Store(t)
	gwFallback := newMockGateway(t)
	seedMirrorSnapshot(t, s3Fallback, "dr-bucket", "cluster-a", buildStreamResources(5), false)
	seedMirrorSnapshot(t, s3Fallback, "dr-bucket", "cluster-a", buildStreamResources(15), false)
	s3Fallback.put("dr-bucket", "cluster-a/stream/sw_records/schemas/latest.json", []byte("{corrupt-latest"))
	s3Fallback.put("dr-bucket", "cluster-a/stream/sw_records/schemas/rev-99.json", []byte("{corrupt-rev"))

	fallbackOut, err := runRestoreCLI(t,
		"restore", "from-remote",
		"-a", gwFallback.server.URL,
		"--target=dr-bucket",
		"--prefix=cluster-a",
		"--s3-endpoint="+s3Fallback.server.URL,
		"--s3-use-path-style",
	)
	require.NoError(t, err)
	var fallbackRes restoreRemoteResult
	require.NoError(t, json.Unmarshal([]byte(fallbackOut), &fallbackRes))
	require.Len(t, fallbackRes.Groups, 1)
	require.Equal(t, int64(15), fallbackRes.Groups[0].Revision)
	require.NotNil(t, gwFallback.streams["sw_records/segment_stream"])

	// 6. Failure cruise logging emits Error record with op_id, group, revision, duration, error.
	sink.reset()
	gwFail := newMockGateway(t)
	gwFail.failPost = true
	_, err = runRestoreCLI(t,
		"restore", "from-remote",
		"-a", gwFail.server.URL,
		"--target=dr-bucket",
		"--prefix=cluster-a",
		"--group=sw_records",
		"--s3-endpoint="+s3Fallback.server.URL,
		"--s3-use-path-style",
	)
	require.Error(t, err)
	errRecords := sink.matching("BYDBCTL.RESTORE")
	require.Len(t, errRecords, 1)
	require.Equal(t, zerolog.ErrorLevel, errRecords[0].level)
	require.NotEmpty(t, errRecords[0].fields["op_id"])
	require.Equal(t, "sw_records", errRecords[0].fields["group"])
	require.Equal(t, float64(15), errRecords[0].fields["revision"])
	require.Contains(t, errRecords[0].fields, "duration")
	require.Contains(t, errRecords[0].fields, "error")
}
