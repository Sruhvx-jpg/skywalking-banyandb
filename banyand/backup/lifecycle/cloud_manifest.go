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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

type cloudManifestFile struct {
	Path           string `json:"path"`
	ChecksumCRC32C string `json:"checksum_crc32c"`
	ETag           string `json:"etag,omitempty"`
	Size           int64  `json:"size"`
}

type cloudReplicaManifest struct {
	SnapshotID     string              `json:"snapshot_id"`
	Group          string              `json:"group"`
	Catalog        string              `json:"catalog"`
	Segment        string              `json:"segment"`
	NodeID         string              `json:"node_id"`
	Parts          []string            `json:"parts"`
	Files          []cloudManifestFile `json:"files"`
	SchemaRevision int64               `json:"schema_revision"`
	ShardID        uint32              `json:"shard_id"`
}

func normalizeReplicaManifest(m *cloudReplicaManifest) cloudReplicaManifest {
	out := *m
	out.Parts = append([]string(nil), m.Parts...)
	sort.Strings(out.Parts)
	out.Files = append([]cloudManifestFile(nil), m.Files...)
	sort.Slice(out.Files, func(i, j int) bool {
		return out.Files[i].Path < out.Files[j].Path
	})
	return out
}

func (m *cloudReplicaManifest) matches(other *cloudReplicaManifest) bool {
	if m == nil || other == nil {
		return false
	}
	a := normalizeReplicaManifest(m)
	b := normalizeReplicaManifest(other)
	return a.SnapshotID == b.SnapshotID &&
		a.Group == b.Group &&
		a.Catalog == b.Catalog &&
		a.Segment == b.Segment &&
		a.NodeID == b.NodeID &&
		a.ShardID == b.ShardID &&
		a.SchemaRevision == b.SchemaRevision &&
		slices.Equal(a.Parts, b.Parts) &&
		slices.Equal(a.Files, b.Files)
}

func marshalReplicaManifest(m *cloudReplicaManifest) ([]byte, error) {
	if m == nil {
		return nil, fmt.Errorf("replica manifest is nil")
	}
	normalized := normalizeReplicaManifest(m)
	data, err := json.MarshalIndent(normalized, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal replica manifest: %w", err)
	}
	return append(data, '\n'), nil
}

func commitReplicaManifest(ctx context.Context, cloudFS remote.FS, manifestPath string, manifest *cloudReplicaManifest) error {
	cond, ok := cloudFS.(remote.ConditionalUploader)
	if !ok {
		return fmt.Errorf("cloud storage backend does not support conditional write-once manifests")
	}
	payload, err := marshalReplicaManifest(manifest)
	if err != nil {
		return err
	}
	err = cond.UploadIfNotExists(ctx, manifestPath, bytes.NewReader(payload))
	if err == nil {
		return nil
	}
	if !errors.Is(err, remote.ErrAlreadyExists) {
		return err
	}
	return verifyExistingManifestMatches(ctx, cloudFS, manifestPath, manifest)
}

func verifyExistingManifestMatches(ctx context.Context, cloudFS remote.FS, manifestPath string, expected *cloudReplicaManifest) error {
	rc, err := cloudFS.Download(ctx, manifestPath)
	if err != nil {
		return fmt.Errorf("download existing cloud manifest %q after collision: %w", manifestPath, err)
	}
	defer rc.Close()

	raw, err := io.ReadAll(rc)
	if err != nil {
		return fmt.Errorf("read existing cloud manifest %q: %w", manifestPath, err)
	}
	var existing cloudReplicaManifest
	if err := json.Unmarshal(raw, &existing); err != nil {
		return fmt.Errorf("parse existing cloud manifest %q: %w", manifestPath, err)
	}
	if !expected.matches(&existing) {
		return fmt.Errorf("%w: existing cloud manifest %q diverges from local snapshot", remote.ErrAlreadyExists, manifestPath)
	}
	return nil
}
