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

// Package mirror implements immutable S3 schema snapshots and CAS pointer management for Disaster Recovery.
package mirror

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

const (
	// SnapshotSchemaVersion identifies the envelope format version of remote schema snapshots.
	SnapshotSchemaVersion = 1
	maxCASAttempts        = 5
)

var (
	protoMarshaler   = protojson.MarshalOptions{UseProtoNames: true}
	protoUnmarshaler = protojson.UnmarshalOptions{DiscardUnknown: true}
)

// Snapshot is the immutable JSON envelope persisted at <catalog>/<group>/schemas/rev-<revision>.json.
type Snapshot struct {
	UpdatedAt         time.Time         `json:"updated_at"`
	GroupName         string            `json:"group_name"`
	Catalog           string            `json:"catalog"`
	Group             json.RawMessage   `json:"group"`
	IndexRules        []json.RawMessage `json:"index_rules,omitempty"`
	Measures          []json.RawMessage `json:"measures,omitempty"`
	Streams           []json.RawMessage `json:"streams,omitempty"`
	Traces            []json.RawMessage `json:"traces,omitempty"`
	IndexRuleBindings []json.RawMessage `json:"index_rule_bindings,omitempty"`
	TopNAggregations  []json.RawMessage `json:"top_n_aggregations,omitempty"`
	SchemaVersion     int               `json:"schema_version"`
	Revision          int64             `json:"revision"`
}

// LatestPointer is the CAS-updated pointer persisted at <catalog>/<group>/schemas/latest.json.
type LatestPointer struct {
	UpdatedAt   time.Time `json:"updated_at"`
	SnapshotKey string    `json:"snapshot_key"`
	Revision    int64     `json:"revision"`
}

// ParsedSnapshot holds typed BanyanDB protobuf resources decoded from a Snapshot.
type ParsedSnapshot struct {
	Group             *commonv1.Group
	CatalogDir        string
	IndexRules        []*databasev1.IndexRule
	Measures          []*databasev1.Measure
	Streams           []*databasev1.Stream
	Traces            []*databasev1.Trace
	IndexRuleBindings []*databasev1.IndexRuleBinding
	TopNAggregations  []*databasev1.TopNAggregation
	Revision          int64
}

// GroupRef identifies a mirrored group found in remote storage.
type GroupRef struct {
	CatalogDir string
	GroupName  string
}

// ResourceCount returns the total number of non-group resources inside the parsed snapshot.
func (p *ParsedSnapshot) ResourceCount() int {
	if p == nil {
		return 0
	}
	count := len(p.IndexRules) + len(p.Measures) + len(p.Streams) + len(p.Traces) +
		len(p.IndexRuleBindings) + len(p.TopNAggregations)
	if p.Group != nil {
		count++
	}
	return count
}

// CatalogDirName returns the canonical S3 directory name for catalog.
func CatalogDirName(catalog commonv1.Catalog) string {
	switch catalog {
	case commonv1.Catalog_CATALOG_MEASURE:
		return "measure"
	case commonv1.Catalog_CATALOG_STREAM:
		return "stream"
	case commonv1.Catalog_CATALOG_TRACE:
		return "trace"
	default:
		return strings.ToLower(catalog.String())
	}
}

// SchemaPrefix returns "<catalog>/<group>/schemas/".
func SchemaPrefix(catalogDir, group string) string {
	return catalogDir + "/" + group + "/schemas/"
}

// RevisionKey returns "<catalog>/<group>/schemas/rev-<rev>.json".
func RevisionKey(catalogDir, group string, revision int64) string {
	return fmt.Sprintf("%srev-%d.json", SchemaPrefix(catalogDir, group), revision)
}

// LatestKey returns "<catalog>/<group>/schemas/latest.json".
func LatestKey(catalogDir, group string) string {
	return SchemaPrefix(catalogDir, group) + "latest.json"
}

// Resources bundles all schema objects belonging to a single group.
type Resources struct {
	Group             *commonv1.Group
	IndexRules        []*databasev1.IndexRule
	Measures          []*databasev1.Measure
	Streams           []*databasev1.Stream
	Traces            []*databasev1.Trace
	IndexRuleBindings []*databasev1.IndexRuleBinding
	TopNAggregations  []*databasev1.TopNAggregation
}

// ComputeRevision returns the maximum ModRevision across group and all child resources.
func ComputeRevision(res Resources) int64 {
	var maxRev int64
	updateMax := func(m *commonv1.Metadata) {
		if m != nil && m.GetModRevision() > maxRev {
			maxRev = m.GetModRevision()
		}
	}
	if res.Group != nil {
		updateMax(res.Group.GetMetadata())
	}
	for _, r := range res.IndexRules {
		updateMax(r.GetMetadata())
	}
	for _, r := range res.Measures {
		updateMax(r.GetMetadata())
	}
	for _, r := range res.Streams {
		updateMax(r.GetMetadata())
	}
	for _, r := range res.Traces {
		updateMax(r.GetMetadata())
	}
	for _, r := range res.IndexRuleBindings {
		updateMax(r.GetMetadata())
	}
	for _, r := range res.TopNAggregations {
		updateMax(r.GetMetadata())
	}
	if maxRev <= 0 {
		maxRev = 1
	}
	return maxRev
}

// MarshalSnapshot builds a deterministic Snapshot from res.
func MarshalSnapshot(res Resources, now time.Time) (*Snapshot, error) {
	if res.Group == nil || res.Group.GetMetadata().GetName() == "" {
		return nil, fmt.Errorf("group metadata is required for schema snapshot")
	}
	groupRaw, err := protoMarshaler.Marshal(res.Group)
	if err != nil {
		return nil, fmt.Errorf("marshal group %s: %w", res.Group.GetMetadata().GetName(), err)
	}
	snap := &Snapshot{
		SchemaVersion: SnapshotSchemaVersion,
		GroupName:     res.Group.GetMetadata().GetName(),
		Catalog:       CatalogDirName(res.Group.GetCatalog()),
		Revision:      ComputeRevision(res),
		UpdatedAt:     now.UTC(),
		Group:         groupRaw,
	}
	if snap.IndexRules, err = marshalSortedProtos(res.IndexRules); err != nil {
		return nil, err
	}
	if snap.Measures, err = marshalSortedProtos(res.Measures); err != nil {
		return nil, err
	}
	if snap.Streams, err = marshalSortedProtos(res.Streams); err != nil {
		return nil, err
	}
	if snap.Traces, err = marshalSortedProtos(res.Traces); err != nil {
		return nil, err
	}
	if snap.IndexRuleBindings, err = marshalSortedProtos(res.IndexRuleBindings); err != nil {
		return nil, err
	}
	if snap.TopNAggregations, err = marshalSortedProtos(res.TopNAggregations); err != nil {
		return nil, err
	}
	return snap, nil
}

type namedProto interface {
	proto.Message
	GetMetadata() *commonv1.Metadata
}

func marshalSortedProtos[T namedProto](items []T) ([]json.RawMessage, error) {
	if len(items) == 0 {
		return nil, nil
	}
	sorted := append([]T(nil), items...)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].GetMetadata().GetName() < sorted[j].GetMetadata().GetName()
	})
	out := make([]json.RawMessage, 0, len(sorted))
	for _, item := range sorted {
		raw, err := protoMarshaler.Marshal(item)
		if err != nil {
			return nil, fmt.Errorf("marshal %s: %w", item.GetMetadata().GetName(), err)
		}
		out = append(out, raw)
	}
	return out, nil
}

// DecodeSnapshot parses raw JSON and validates all embedded protobuf resources.
func DecodeSnapshot(raw []byte) (*ParsedSnapshot, error) {
	var snap Snapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("unmarshal schema snapshot: %w", err)
	}
	if snap.SchemaVersion != SnapshotSchemaVersion {
		return nil, fmt.Errorf("unsupported schema snapshot version %d", snap.SchemaVersion)
	}
	if len(snap.Group) == 0 {
		return nil, fmt.Errorf("schema snapshot missing group payload")
	}
	var group commonv1.Group
	if err := protoUnmarshaler.Unmarshal(snap.Group, &group); err != nil {
		return nil, fmt.Errorf("unmarshal group proto: %w", err)
	}
	if group.GetMetadata().GetName() == "" {
		return nil, fmt.Errorf("schema snapshot group missing metadata name")
	}
	catalogDir := snap.Catalog
	if catalogDir == "" {
		catalogDir = CatalogDirName(group.GetCatalog())
	}
	parsed := &ParsedSnapshot{
		Group:      &group,
		CatalogDir: catalogDir,
		Revision:   snap.Revision,
	}
	var err error
	if parsed.IndexRules, err = unmarshalProtos(snap.IndexRules, func() *databasev1.IndexRule { return &databasev1.IndexRule{} }); err != nil {
		return nil, err
	}
	if parsed.Measures, err = unmarshalProtos(snap.Measures, func() *databasev1.Measure { return &databasev1.Measure{} }); err != nil {
		return nil, err
	}
	if parsed.Streams, err = unmarshalProtos(snap.Streams, func() *databasev1.Stream { return &databasev1.Stream{} }); err != nil {
		return nil, err
	}
	if parsed.Traces, err = unmarshalProtos(snap.Traces, func() *databasev1.Trace { return &databasev1.Trace{} }); err != nil {
		return nil, err
	}
	if parsed.IndexRuleBindings, err = unmarshalProtos(snap.IndexRuleBindings, func() *databasev1.IndexRuleBinding { return &databasev1.IndexRuleBinding{} }); err != nil {
		return nil, err
	}
	if parsed.TopNAggregations, err = unmarshalProtos(snap.TopNAggregations, func() *databasev1.TopNAggregation { return &databasev1.TopNAggregation{} }); err != nil {
		return nil, err
	}
	return parsed, nil
}

func unmarshalProtos[T proto.Message](raws []json.RawMessage, alloc func() T) ([]T, error) {
	if len(raws) == 0 {
		return nil, nil
	}
	out := make([]T, 0, len(raws))
	for _, raw := range raws {
		msg := alloc()
		if err := protoUnmarshaler.Unmarshal(raw, msg); err != nil {
			return nil, fmt.Errorf("unmarshal %T proto: %w", msg, err)
		}
		out = append(out, msg)
	}
	return out, nil
}

// SyncGroupSchema writes rev-<rev>.json write-once and advances latest.json via CAS If-Match.
func SyncGroupSchema(ctx context.Context, rfs remote.FS, snap *Snapshot) (bool, error) {
	if rfs == nil {
		return false, fmt.Errorf("remote filesystem is nil")
	}
	if snap == nil {
		return false, fmt.Errorf("schema snapshot is nil")
	}
	condCreate, ok := rfs.(remote.ConditionalUploader)
	if !ok {
		return false, fmt.Errorf("remote filesystem does not support ConditionalUploader")
	}
	condUpdate, ok := rfs.(remote.ConditionalUpdater)
	if !ok {
		return false, fmt.Errorf("remote filesystem does not support ConditionalUpdater")
	}
	statFS, ok := rfs.(remote.StatFS)
	if !ok {
		return false, fmt.Errorf("remote filesystem does not support StatFS")
	}

	snapData, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return false, fmt.Errorf("marshal schema snapshot: %w", err)
	}
	snapData = append(snapData, '\n')

	revKey := RevisionKey(snap.Catalog, snap.GroupName, snap.Revision)
	if err = condCreate.UploadIfNotExists(ctx, revKey, bytes.NewReader(snapData)); err != nil && !errors.Is(err, remote.ErrAlreadyExists) {
		return false, fmt.Errorf("upload immutable schema snapshot %q: %w", revKey, err)
	}

	ptr := LatestPointer{
		Revision:    snap.Revision,
		SnapshotKey: revKey,
		UpdatedAt:   snap.UpdatedAt,
	}
	ptrData, err := json.MarshalIndent(ptr, "", "  ")
	if err != nil {
		return false, fmt.Errorf("marshal latest pointer: %w", err)
	}
	ptrData = append(ptrData, '\n')

	latestKey := LatestKey(snap.Catalog, snap.GroupName)
	for attempt := 0; attempt < maxCASAttempts; attempt++ {
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		info, statErr := statFS.Stat(ctx, latestKey)
		if statErr != nil {
			createErr := condCreate.UploadIfNotExists(ctx, latestKey, bytes.NewReader(ptrData))
			if createErr == nil {
				return true, nil
			}
			if errors.Is(createErr, remote.ErrAlreadyExists) {
				continue
			}
			return false, fmt.Errorf("create schema latest pointer %q: %w", latestKey, createErr)
		}

		curPtr, readErr := readLatestPointer(ctx, rfs, latestKey)
		if readErr == nil && curPtr.Revision >= snap.Revision {
			return false, nil
		}

		if _, casErr := condUpdate.UploadIfMatch(ctx, latestKey, bytes.NewReader(ptrData), info.ETag); casErr != nil {
			if errors.Is(casErr, remote.ErrPreconditionFailed) {
				continue
			}
			return false, fmt.Errorf("CAS update schema latest pointer %q: %w", latestKey, casErr)
		}
		return true, nil
	}
	return false, fmt.Errorf("exceeded %d CAS attempts updating %q", maxCASAttempts, latestKey)
}

func readLatestPointer(ctx context.Context, rfs remote.FS, latestKey string) (*LatestPointer, error) {
	rc, err := rfs.Download(ctx, latestKey)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	var ptr LatestPointer
	if err := json.Unmarshal(raw, &ptr); err != nil {
		return nil, err
	}
	if ptr.SnapshotKey == "" || ptr.Revision <= 0 {
		return nil, fmt.Errorf("invalid latest pointer %q", latestKey)
	}
	return &ptr, nil
}

// LoadGroupSchema loads the latest valid schema snapshot for catalogDir/group,
// falling back to the highest valid rev-<N>.json if latest.json is missing or corrupted.
func LoadGroupSchema(ctx context.Context, rfs remote.FS, catalogDir, group string) (*ParsedSnapshot, error) {
	if rfs == nil {
		return nil, fmt.Errorf("remote filesystem is nil")
	}
	latestKey := LatestKey(catalogDir, group)
	if ptr, err := readLatestPointer(ctx, rfs, latestKey); err == nil {
		if parsed, snapErr := downloadAndDecodeSnapshot(ctx, rfs, ptr.SnapshotKey); snapErr == nil {
			return parsed, nil
		}
	}

	keys, err := rfs.List(ctx, SchemaPrefix(catalogDir, group))
	if err != nil {
		return nil, fmt.Errorf("list schema snapshots for %s/%s: %w", catalogDir, group, err)
	}
	type revKey struct {
		key string
		rev int64
	}
	var candidates []revKey
	for _, k := range keys {
		rev, ok := parseRevisionFromKey(k)
		if !ok {
			continue
		}
		candidates = append(candidates, revKey{key: k, rev: rev})
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].rev > candidates[j].rev
	})
	for _, c := range candidates {
		if parsed, snapErr := downloadAndDecodeSnapshot(ctx, rfs, c.key); snapErr == nil {
			return parsed, nil
		}
	}
	return nil, fmt.Errorf("no valid schema snapshot found under %q", SchemaPrefix(catalogDir, group))
}

func downloadAndDecodeSnapshot(ctx context.Context, rfs remote.FS, key string) (*ParsedSnapshot, error) {
	rc, err := rfs.Download(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	return DecodeSnapshot(raw)
}

func parseRevisionFromKey(key string) (int64, bool) {
	idx := strings.LastIndex(key, "/rev-")
	if idx < 0 {
		return 0, false
	}
	rest := key[idx+len("/rev-"):]
	if !strings.HasSuffix(rest, ".json") {
		return 0, false
	}
	rawNum := strings.TrimSuffix(rest, ".json")
	rev, err := strconv.ParseInt(rawNum, 10, 64)
	if err != nil || rev <= 0 {
		return 0, false
	}
	return rev, true
}

// DiscoverSchemaGroups lists all mirrored (catalog, group) pairs under the remote root.
func DiscoverSchemaGroups(ctx context.Context, rfs remote.FS) ([]GroupRef, error) {
	if rfs == nil {
		return nil, fmt.Errorf("remote filesystem is nil")
	}
	keys, err := rfs.List(ctx, "")
	if err != nil {
		return nil, fmt.Errorf("list remote schema groups: %w", err)
	}
	seen := make(map[GroupRef]struct{})
	for _, k := range keys {
		parts := strings.Split(k, "/")
		if len(parts) < 4 || parts[2] != "schemas" {
			continue
		}
		ref := GroupRef{CatalogDir: parts[0], GroupName: parts[1]}
		seen[ref] = struct{}{}
	}
	out := make([]GroupRef, 0, len(seen))
	for ref := range seen {
		out = append(out, ref)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CatalogDir != out[j].CatalogDir {
			return out[i].CatalogDir < out[j].CatalogDir
		}
		return out[i].GroupName < out[j].GroupName
	})
	return out, nil
}
