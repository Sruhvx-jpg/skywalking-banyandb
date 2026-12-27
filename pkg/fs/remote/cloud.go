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

package remote

import (
	"context"
	"io"
	"time"
)

// ObjectInfo holds cloud object metadata returned without downloading the object body.
type ObjectInfo struct {
	ETag           string
	ChecksumCRC32C string
	Size           int64
}

// StatFS inspects cloud object metadata (used to verify size and CRC32C before pruning local disk).
type StatFS interface {
	FS
	Stat(ctx context.Context, path string) (ObjectInfo, error)
}

// RangeReaderFS streams a byte range [offset, offset+length) from a cloud object without downloading the full object.
type RangeReaderFS interface {
	FS
	DownloadRange(ctx context.Context, path string, offset, length int64) (io.ReadCloser, error)
}

// ConditionalUploader writes an object to cloud storage only if no object exists at path yet.
// Used for immutable .snp manifests so a collision fails with ErrAlreadyExists instead of overwriting.
type ConditionalUploader interface {
	FS
	UploadIfNotExists(ctx context.Context, path string, data io.Reader) error
}

// ConditionalUpdater writes an object only if its current remote ETag matches expectedETag (If-Match CAS).
type ConditionalUpdater interface {
	FS
	UploadIfMatch(ctx context.Context, path string, data io.Reader, expectedETag string) (ObjectInfo, error)
}

// IncompleteUploadCleaner aborts abandoned multipart uploads older than olderThan under prefix.
// Implemented only by backends that retain uncommitted multipart uploads indefinitely (e.g. s3FS).
type IncompleteUploadCleaner interface {
	FS
	AbortIncompleteUploads(ctx context.Context, prefix string, olderThan time.Duration) error
}

// IncompleteUploadCleanupStats reports per-sweep multipart upload cleanup outcomes.
type IncompleteUploadCleanupStats struct {
	Aborted int
	Failed  int
}

// IncompleteUploadStatsCleaner extends IncompleteUploadCleaner with per-sweep abort/failure counts.
type IncompleteUploadStatsCleaner interface {
	IncompleteUploadCleaner
	AbortIncompleteUploadsWithStats(ctx context.Context, prefix string, olderThan time.Duration) (IncompleteUploadCleanupStats, error)
}
