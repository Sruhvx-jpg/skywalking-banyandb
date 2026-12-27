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

package aws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

func newTestCleanupFS(t *testing.T, bucketPath, endpoint string, fixedNow time.Time) *s3FS {
	t.Helper()
	setUploadTestAWSEnv(t)

	fs, err := NewFSWithContext(context.Background(), bucketPath, &config2.FsConfig{
		S3: &config2.S3Config{
			Endpoint:     endpoint,
			UsePathStyle: true,
		},
	})
	if err != nil {
		t.Fatalf("NewFSWithContext failed: %v", err)
	}
	s3fs := fs.(*s3FS)
	s3fs.now = func() time.Time { return fixedNow }
	s3fs.cleanupBaseBackoff = time.Millisecond
	s3fs.cleanupMaxBackoff = 5 * time.Millisecond
	return s3fs
}

func writeXMLError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(status)
	_, _ = fmt.Fprintf(w, `<Error><Code>%s</Code><Message>%s</Message></Error>`, code, msg)
}

func writeListUploadsXML(w http.ResponseWriter, bucket string, isTruncated bool, nextKey, nextUploadID string, uploadsXML string) {
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>%s</Bucket>
  <NextKeyMarker>%s</NextKeyMarker>
  <NextUploadIdMarker>%s</NextUploadIdMarker>
  <IsTruncated>%t</IsTruncated>
  %s
</ListMultipartUploadsResult>`, bucket, nextKey, nextUploadID, isTruncated, uploadsXML)
}

func writeListPartsXML(w http.ResponseWriter, bucket, key, uploadID string, isTruncated bool, nextMarker string, partNumbers ...int) {
	var parts strings.Builder
	for _, n := range partNumbers {
		_, _ = fmt.Fprintf(&parts, `<Part><PartNumber>%d</PartNumber><ETag>"etag-%d"</ETag><Size>1024</Size></Part>`, n, n)
	}
	w.Header().Set("Content-Type", "application/xml")
	w.WriteHeader(http.StatusOK)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="UTF-8"?>
<ListPartsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Bucket>%s</Bucket>
  <Key>%s</Key>
  <UploadId>%s</UploadId>
  <NextPartNumberMarker>%s</NextPartNumberMarker>
  <IsTruncated>%t</IsTruncated>
  %s
</ListPartsResult>`, bucket, key, uploadID, nextMarker, isTruncated, parts.String())
}

func TestS3FSAbortIncompleteUploads_PaginationAndMarkers(t *testing.T) {
	fixedNow := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	oldTime := fixedNow.Add(-48 * time.Hour).Format(time.RFC3339)

	t.Run("paginates_all_pages_and_aborts_each_upload", func(t *testing.T) {
		var (
			mu          sync.Mutex
			listQueries []string
			abortedIDs  []string
			listCalls   int
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				mu.Lock()
				listCalls++
				call := listCalls
				listQueries = append(listQueries, r.URL.RawQuery)
				mu.Unlock()

				if call == 1 {
					if q.Get("prefix") != "cluster-a/seg-1/" {
						t.Errorf("page 1 prefix = %q, want %q", q.Get("prefix"), "cluster-a/seg-1/")
					}
					if q.Get("key-marker") != "" || q.Get("upload-id-marker") != "" {
						t.Errorf("page 1 unexpected markers: key=%q uploadId=%q", q.Get("key-marker"), q.Get("upload-id-marker"))
					}
					uploads := fmt.Sprintf(
						`<Upload><Key>cluster-a/seg-1/a.bin</Key><UploadId>u-1</UploadId><Initiated>%s</Initiated></Upload>`+
							`<Upload><Key>cluster-a/seg-1/b.bin</Key><UploadId>u-2</UploadId><Initiated>%s</Initiated></Upload>`,
						oldTime, oldTime,
					)
					writeListUploadsXML(w, "my-bucket", true, "cluster-a/seg-1/b.bin", "u-2", uploads)
					return
				}
				if q.Get("key-marker") != "cluster-a/seg-1/b.bin" || q.Get("upload-id-marker") != "u-2" {
					t.Errorf("page 2 markers = (%q, %q), want (cluster-a/seg-1/b.bin, u-2)", q.Get("key-marker"), q.Get("upload-id-marker"))
				}
				uploads := fmt.Sprintf(`<Upload><Key>cluster-a/seg-1/c.bin</Key><UploadId>u-3</UploadId><Initiated>%s</Initiated></Upload>`, oldTime)
				writeListUploadsXML(w, "my-bucket", false, "", "", uploads)

			case r.Method == http.MethodDelete && q.Has("uploadId"):
				mu.Lock()
				abortedIDs = append(abortedIDs, q.Get("uploadId"))
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)

			case r.Method == http.MethodGet && q.Has("uploadId"):
				writeListPartsXML(w, "my-bucket", strings.TrimPrefix(r.URL.Path, "/my-bucket/"), q.Get("uploadId"), false, "")

			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket/cluster-a", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg-1/", 24*time.Hour)
		if err != nil {
			t.Fatalf("AbortIncompleteUploadsWithStats failed: %v", err)
		}
		if stats.Aborted != 3 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want {Aborted:3 Failed:0}", stats)
		}
		if listCalls != 2 || len(listQueries) != 2 {
			t.Fatalf("listCalls = %d, want 2", listCalls)
		}
		if strings.Join(abortedIDs, ",") != "u-1,u-2,u-3" {
			t.Fatalf("abortedIDs = %v, want [u-1 u-2 u-3]", abortedIDs)
		}
	})

	t.Run("empty_prefix_and_empty_base_omits_prefix_query_param", func(t *testing.T) {
		var sawPrefixParam atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Has("prefix") {
				sawPrefixParam.Store(true)
			}
			writeListUploadsXML(w, "my-bucket", false, "", "", "")
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		if err := s3fs.AbortIncompleteUploads(context.Background(), "", 24*time.Hour); err != nil {
			t.Fatalf("AbortIncompleteUploads failed: %v", err)
		}
		if sawPrefixParam.Load() {
			t.Fatal("expected empty prefix with empty basePath to omit S3 prefix query param")
		}
	})

	t.Run("stalled_pagination_markers_do_not_loop_forever", func(t *testing.T) {
		var listCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			if r.Method == http.MethodGet && q.Has("uploads") {
				listCalls.Add(1)
				// Always returns the exact same markers with IsTruncated=true.
				writeListUploadsXML(w, "my-bucket", true, "stuck-key", "stuck-id", "")
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		_, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "", 24*time.Hour)
		if err == nil || !strings.Contains(err.Error(), "markers did not advance") {
			t.Fatalf("err = %v, want stalled marker error", err)
		}
		if got := listCalls.Load(); got != 2 {
			t.Fatalf("listCalls = %d, want 2 (initial + stalled second page)", got)
		}
	})

	t.Run("prefix_isolation_prevents_sibling_replica_and_basepath_bleed", func(t *testing.T) {
		type mpuEntry struct {
			key string
			id  string
		}
		allUploads := []mpuEntry{
			{key: "prod/seg-1/replicas/node-1/part.bin", id: "u-node-1"},
			{key: "prod/seg-1/replicas/node-10/part.bin", id: "u-node-10"},
			{key: "prod-staging/seg-1/replicas/node-1/part.bin", id: "u-staging"},
		}
		var (
			mu          sync.Mutex
			gotPrefixes []string
			abortedIDs  []string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				prefix := q.Get("prefix")
				mu.Lock()
				gotPrefixes = append(gotPrefixes, prefix)
				mu.Unlock()
				var sb strings.Builder
				for _, u := range allUploads {
					if strings.HasPrefix(u.key, prefix) {
						_, _ = fmt.Fprintf(&sb, `<Upload><Key>%s</Key><UploadId>%s</UploadId><Initiated>%s</Initiated></Upload>`, u.key, u.id, oldTime)
					}
				}
				writeListUploadsXML(w, "my-bucket", false, "", "", sb.String())
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				mu.Lock()
				abortedIDs = append(abortedIDs, q.Get("uploadId"))
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				writeListPartsXML(w, "my-bucket", strings.TrimPrefix(r.URL.Path, "/my-bucket/"), q.Get("uploadId"), false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket/prod", srv.URL, fixedNow)

		// Replica trailing-slash prefix MUST NOT match node-10.
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg-1/replicas/node-1/", 0)
		if err != nil {
			t.Fatalf("replica sweep failed: %v", err)
		}
		if stats.Aborted != 1 || stats.Failed != 0 || strings.Join(abortedIDs, ",") != "u-node-1" {
			t.Fatalf("replica sweep got stats=%+v aborted=%v, want only u-node-1", stats, abortedIDs)
		}

		// Empty prefix with basePath "prod" MUST send "prod/" and MUST NOT match "prod-staging/".
		abortedIDs = nil
		stats, err = s3fs.AbortIncompleteUploadsWithStats(context.Background(), "", 24*time.Hour)
		if err != nil {
			t.Fatalf("basePath sweep failed: %v", err)
		}
		if stats.Aborted != 2 || stats.Failed != 0 || strings.Join(abortedIDs, ",") != "u-node-1,u-node-10" {
			t.Fatalf("basePath sweep got stats=%+v aborted=%v, want [u-node-1 u-node-10] (excluding u-staging)", stats, abortedIDs)
		}
		if strings.Join(gotPrefixes, ",") != "prod/seg-1/replicas/node-1/,prod/" {
			t.Fatalf("sent prefixes = %v, want [prod/seg-1/replicas/node-1/ prod/]", gotPrefixes)
		}
	})

	t.Run("minio_exact_key_prefix_fallback_filters_client_side_with_strict_isolation", func(t *testing.T) {
		type mpuEntry struct {
			key string
			id  string
		}
		allUploads := []mpuEntry{
			{key: "prod/seg-1/replicas/node-1/part.bin", id: "u-node-1"},
			{key: "prod/seg-1/replicas/node-10/part.bin", id: "u-node-10"},
			{key: "prod-staging/seg-1/replicas/node-1/part.bin", id: "u-staging"},
		}
		var (
			mu          sync.Mutex
			gotPrefixes []string
			abortedIDs  []string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				prefix := q.Get("prefix")
				mu.Lock()
				gotPrefixes = append(gotPrefixes, prefix)
				mu.Unlock()
				var sb strings.Builder
				for _, u := range allUploads {
					// Emulate MinIO: empty prefix returns all uploads; non-empty prefix matches exact key only.
					if prefix == "" || u.key == prefix {
						_, _ = fmt.Fprintf(&sb, `<Upload><Key>%s</Key><UploadId>%s</UploadId><Initiated>%s</Initiated></Upload>`, u.key, u.id, oldTime)
					}
				}
				writeListUploadsXML(w, "my-bucket", false, "", "", sb.String())
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				mu.Lock()
				abortedIDs = append(abortedIDs, q.Get("uploadId"))
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				writeListPartsXML(w, "my-bucket", strings.TrimPrefix(r.URL.Path, "/my-bucket/"), q.Get("uploadId"), false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket/prod", srv.URL, fixedNow)

		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg-1/replicas/node-1/", 0)
		if err != nil {
			t.Fatalf("replica sweep with MinIO fallback failed: %v", err)
		}
		if stats.Aborted != 1 || stats.Failed != 0 || strings.Join(abortedIDs, ",") != "u-node-1" {
			t.Fatalf("replica sweep got stats=%+v aborted=%v, want only u-node-1", stats, abortedIDs)
		}
		if strings.Join(gotPrefixes, "|") != "prod/seg-1/replicas/node-1/|" {
			t.Fatalf("sent prefixes = %v, want [prod/seg-1/replicas/node-1/ \"\"]", gotPrefixes)
		}
	})
}

func TestS3FSAbortIncompleteUploads_AgeCutoffFiltering(t *testing.T) {
	fixedNow := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	olderThan := 24 * time.Hour
	cutoff := fixedNow.Add(-olderThan)

	oldUploadTime := cutoff.Add(-time.Second).Format(time.RFC3339)
	exactCutoffTime := cutoff.Format(time.RFC3339)
	freshUploadTime := cutoff.Add(time.Hour).Format(time.RFC3339)
	futureSkewedTime := fixedNow.Add(5 * time.Second).Format(time.RFC3339)

	uploadsXML := fmt.Sprintf(
		`<Upload><Key>seg/old.bin</Key><UploadId>u-old</UploadId><Initiated>%s</Initiated></Upload>`+
			`<Upload><Key>seg/exact.bin</Key><UploadId>u-exact</UploadId><Initiated>%s</Initiated></Upload>`+
			`<Upload><Key>seg/fresh.bin</Key><UploadId>u-fresh</UploadId><Initiated>%s</Initiated></Upload>`+
			`<Upload><Key>seg/future-skew.bin</Key><UploadId>u-future</UploadId><Initiated>%s</Initiated></Upload>`+
			`<Upload><Key>seg/no-time.bin</Key><UploadId>u-notime</UploadId></Upload>`,
		oldUploadTime, exactCutoffTime, freshUploadTime, futureSkewedTime,
	)

	t.Run("positive_olderThan_skips_fresh_exact_and_missing_initiated", func(t *testing.T) {
		var (
			mu      sync.Mutex
			aborted []string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				mu.Lock()
				aborted = append(aborted, q.Get("uploadId"))
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				writeListPartsXML(w, "my-bucket", strings.TrimPrefix(r.URL.Path, "/my-bucket/"), q.Get("uploadId"), false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", olderThan)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stats.Aborted != 1 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want {Aborted:1 Failed:0}", stats)
		}
		if strings.Join(aborted, ",") != "u-old" {
			t.Fatalf("aborted = %v, want [u-old]", aborted)
		}
	})

	t.Run("zero_olderThan_aborts_all_under_prefix", func(t *testing.T) {
		var (
			mu      sync.Mutex
			aborted []string
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				mu.Lock()
				aborted = append(aborted, q.Get("uploadId"))
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				writeListPartsXML(w, "my-bucket", strings.TrimPrefix(r.URL.Path, "/my-bucket/"), q.Get("uploadId"), false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stats.Aborted != 5 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want {Aborted:5 Failed:0}", stats)
		}
		if strings.Join(aborted, ",") != "u-old,u-exact,u-fresh,u-future,u-notime" {
			t.Fatalf("aborted = %v, want all 5 uploads including future-skewed timestamp", aborted)
		}
	})

	t.Run("zero_olderThan_aborts_future_skewed_ntp_timestamp", func(t *testing.T) {
		futureXML := fmt.Sprintf(`<Upload><Key>seg/crashed-skew.bin</Key><UploadId>u-skew</UploadId><Initiated>%s</Initiated></Upload>`, futureSkewedTime)
		var aborted atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", futureXML)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-skew":
				aborted.Store(true)
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Get("uploadId") == "u-skew":
				writeListPartsXML(w, "my-bucket", "seg/crashed-skew.bin", "u-skew", false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !aborted.Load() || stats.Aborted != 1 || stats.Failed != 0 {
			t.Fatalf("future-skewed upload was not aborted on olderThan=0: aborted=%v stats=%+v", aborted.Load(), stats)
		}
	})

	t.Run("negative_olderThan_rejected_without_s3_calls", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", -time.Second)
		if err == nil {
			t.Fatal("expected error for negative olderThan, got nil")
		}
		if stats.Aborted != 0 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want zero stats", stats)
		}
		if calls.Load() != 0 {
			t.Fatalf("expected 0 S3 calls on negative olderThan, got %d", calls.Load())
		}
	})
}

func TestS3FSAbortIncompleteUploads_ConcurrentNoSuchUploadIdempotent(t *testing.T) {
	fixedNow := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	oldTime := fixedNow.Add(-48 * time.Hour).Format(time.RFC3339)

	t.Run("no_such_upload_on_abort_and_list_parts", func(t *testing.T) {
		var (
			abortCalls     atomic.Int32
			listPartsCalls atomic.Int32
		)

		uploadsXML := fmt.Sprintf(
			`<Upload><Key>seg/gone-abort.bin</Key><UploadId>u-gone-abort</UploadId><Initiated>%s</Initiated></Upload>`+
				`<Upload><Key>seg/gone-list.bin</Key><UploadId>u-gone-list</UploadId><Initiated>%s</Initiated></Upload>`+
				`<Upload><Key>seg/bare-404.bin</Key><UploadId>u-bare-404</UploadId><Initiated>%s</Initiated></Upload>`,
			oldTime, oldTime, oldTime,
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				abortCalls.Add(1)
				switch q.Get("uploadId") {
				case "u-gone-abort":
					writeXMLError(w, http.StatusNotFound, "NoSuchUpload", "already aborted by concurrent sweep")
				case "u-bare-404":
					w.WriteHeader(http.StatusNotFound)
				default:
					w.WriteHeader(http.StatusNoContent)
				}
			case r.Method == http.MethodGet && q.Has("uploadId"):
				listPartsCalls.Add(1)
				writeXMLError(w, http.StatusNotFound, "NoSuchUpload", "upload no longer exists")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stats.Aborted != 3 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want {Aborted:3 Failed:0}", stats)
		}
		if abortCalls.Load() != 3 || listPartsCalls.Load() != 1 {
			t.Fatalf("calls = (abort=%d listParts=%d), want (3, 1)", abortCalls.Load(), listPartsCalls.Load())
		}
	})
}

func TestS3FSAbortIncompleteUploads_InFlightPartAndPaginatedListParts(t *testing.T) {
	fixedNow := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	oldTime := fixedNow.Add(-48 * time.Hour).Format(time.RFC3339)

	t.Run("inflight_part_completes_during_abort_then_reaborts_cleanly", func(t *testing.T) {
		var (
			abortCalls     atomic.Int32
			listPartsCalls atomic.Int32
		)

		uploadsXML := fmt.Sprintf(`<Upload><Key>seg/race.bin</Key><UploadId>u-race</UploadId><Initiated>%s</Initiated></Upload>`, oldTime)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-race":
				abortCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Get("uploadId") == "u-race":
				call := listPartsCalls.Add(1)
				if call == 1 {
					// Simulate an in-flight part landing right after the first abort.
					writeListPartsXML(w, "my-bucket", "seg/race.bin", "u-race", false, "", 7)
					return
				}
				writeListPartsXML(w, "my-bucket", "seg/race.bin", "u-race", false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stats.Aborted != 1 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want {Aborted:1 Failed:0}", stats)
		}
		if abortCalls.Load() != 2 || listPartsCalls.Load() != 2 {
			t.Fatalf("calls = (abort=%d listParts=%d), want (2, 2)", abortCalls.Load(), listPartsCalls.Load())
		}
	})

	t.Run("paginated_list_parts_detects_part_on_second_page_and_retries", func(t *testing.T) {
		var (
			mu          sync.Mutex
			abortCalls  int
			listMarkers []string
		)

		uploadsXML := fmt.Sprintf(`<Upload><Key>seg/paged.bin</Key><UploadId>u-paged</UploadId><Initiated>%s</Initiated></Upload>`, oldTime)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Get("uploadId") == "u-paged":
				mu.Lock()
				abortCalls++
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Get("uploadId") == "u-paged":
				marker := q.Get("part-number-marker")
				mu.Lock()
				attempt := abortCalls
				listMarkers = append(listMarkers, marker)
				mu.Unlock()

				if attempt == 1 {
					if marker == "" {
						// Page 1 empty, truncated -> must keep paging to page 2!
						writeListPartsXML(w, "my-bucket", "seg/paged.bin", "u-paged", true, "1000")
						return
					}
					if marker == "1000" {
						// Page 2 has a stray part -> forces re-abort!
						writeListPartsXML(w, "my-bucket", "seg/paged.bin", "u-paged", false, "", 1001)
						return
					}
				}
				// Attempt 2: two empty pages ending with IsTruncated=false.
				if marker == "" {
					writeListPartsXML(w, "my-bucket", "seg/paged.bin", "u-paged", true, "1000")
					return
				}
				writeListPartsXML(w, "my-bucket", "seg/paged.bin", "u-paged", false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if stats.Aborted != 1 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want {Aborted:1 Failed:0}", stats)
		}
		if abortCalls != 2 {
			t.Fatalf("abortCalls = %d, want 2", abortCalls)
		}
		if strings.Join(listMarkers, ",") != ",1000,,1000" {
			t.Fatalf("listMarkers = %v, want [\"\" \"1000\" \"\" \"1000\"]", listMarkers)
		}
	})
}

func TestS3FSAbortIncompleteUploads_PermissionDeniedNoRetry(t *testing.T) {
	fixedNow := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	oldTime := fixedNow.Add(-48 * time.Hour).Format(time.RFC3339)

	t.Run("denied_list_bucket_multipart_uploads", func(t *testing.T) {
		var listCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && r.URL.Query().Has("uploads") {
				listCalls.Add(1)
				writeXMLError(w, http.StatusForbidden, "AccessDenied", "list multipart uploads denied")
				return
			}
			w.WriteHeader(http.StatusBadRequest)
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if !errors.Is(err, remote.ErrCleanupPermissionDenied) {
			t.Fatalf("err = %v, want remote.ErrCleanupPermissionDenied", err)
		}
		for _, action := range []string{"s3:ListBucketMultipartUploads", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"} {
			if !strings.Contains(err.Error(), action) {
				t.Fatalf("err = %q missing IAM action %q", err.Error(), action)
			}
		}
		if stats.Aborted != 0 || stats.Failed != 1 {
			t.Fatalf("stats = %+v, want {Aborted:0 Failed:1}", stats)
		}
		if listCalls.Load() != 1 {
			t.Fatalf("listCalls = %d, want 1 (zero retries on 403)", listCalls.Load())
		}
	})

	t.Run("denied_list_multipart_upload_parts_stops_without_retrying", func(t *testing.T) {
		var (
			abortCalls     atomic.Int32
			listPartsCalls atomic.Int32
		)
		uploadsXML := fmt.Sprintf(
			`<Upload><Key>seg/a.bin</Key><UploadId>u-1</UploadId><Initiated>%s</Initiated></Upload>`+
				`<Upload><Key>seg/b.bin</Key><UploadId>u-2</UploadId><Initiated>%s</Initiated></Upload>`,
			oldTime, oldTime,
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				abortCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				listPartsCalls.Add(1)
				writeXMLError(w, http.StatusForbidden, "AccessDenied", "list parts denied")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if !errors.Is(err, remote.ErrCleanupPermissionDenied) {
			t.Fatalf("err = %v, want remote.ErrCleanupPermissionDenied", err)
		}
		if !strings.Contains(err.Error(), "s3:ListMultipartUploadParts") {
			t.Fatalf("err = %q missing s3:ListMultipartUploadParts", err.Error())
		}
		if stats.Aborted != 0 || stats.Failed != 1 {
			t.Fatalf("stats = %+v, want {Aborted:0 Failed:1}", stats)
		}
		if abortCalls.Load() != 1 || listPartsCalls.Load() != 1 {
			t.Fatalf("calls = (abort=%d listParts=%d), want (1, 1) with zero retries and immediate stop", abortCalls.Load(), listPartsCalls.Load())
		}
	})

	t.Run("denied_abort_multipart_upload_stops_without_retrying", func(t *testing.T) {
		var abortCalls atomic.Int32
		uploadsXML := fmt.Sprintf(`<Upload><Key>seg/a.bin</Key><UploadId>u-1</UploadId><Initiated>%s</Initiated></Upload>`, oldTime)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				abortCalls.Add(1)
				writeXMLError(w, http.StatusForbidden, "AccessDenied", "abort denied")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if !errors.Is(err, remote.ErrCleanupPermissionDenied) {
			t.Fatalf("err = %v, want remote.ErrCleanupPermissionDenied", err)
		}
		if !strings.Contains(err.Error(), "s3:AbortMultipartUpload") {
			t.Fatalf("err = %q missing s3:AbortMultipartUpload", err.Error())
		}
		if stats.Aborted != 0 || stats.Failed != 1 {
			t.Fatalf("stats = %+v, want {Aborted:0 Failed:1}", stats)
		}
		if abortCalls.Load() != 1 {
			t.Fatalf("abortCalls = %d, want 1", abortCalls.Load())
		}
	})
}

func TestS3FSAbortIncompleteUploads_ExhaustionDeadlineAndCancel(t *testing.T) {
	fixedNow := time.Date(2026, 6, 2, 12, 0, 0, 0, time.UTC)
	oldTime := fixedNow.Add(-48 * time.Hour).Format(time.RFC3339)

	t.Run("max_attempts_exhausted_reports_failure_and_continues_remaining_uploads", func(t *testing.T) {
		var (
			stuckAborts atomic.Int32
			okAborts    atomic.Int32
		)
		uploadsXML := fmt.Sprintf(
			`<Upload><Key>seg/stuck.bin</Key><UploadId>u-stuck</UploadId><Initiated>%s</Initiated></Upload>`+
				`<Upload><Key>seg/ok.bin</Key><UploadId>u-ok</UploadId><Initiated>%s</Initiated></Upload>`,
			oldTime, oldTime,
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				if q.Get("uploadId") == "u-stuck" {
					stuckAborts.Add(1)
				} else {
					okAborts.Add(1)
				}
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				if q.Get("uploadId") == "u-stuck" {
					writeListPartsXML(w, "my-bucket", "seg/stuck.bin", "u-stuck", false, "", 1)
					return
				}
				writeListPartsXML(w, "my-bucket", "seg/ok.bin", "u-ok", false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		s3fs.cleanupMaxAttempts = 3

		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if err == nil {
			t.Fatal("expected error when stuck upload exhausts verification retries")
		}
		if stats.Aborted != 1 || stats.Failed != 1 {
			t.Fatalf("stats = %+v, want {Aborted:1 Failed:1}", stats)
		}
		if stuckAborts.Load() != 3 || okAborts.Load() != 1 {
			t.Fatalf("aborts = (stuck=%d ok=%d), want (3, 1)", stuckAborts.Load(), okAborts.Load())
		}
	})

	t.Run("context_deadline_expiry_returns_error_and_failed_count", func(t *testing.T) {
		uploadsXML := fmt.Sprintf(`<Upload><Key>seg/slow.bin</Key><UploadId>u-slow</UploadId><Initiated>%s</Initiated></Upload>`, oldTime)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				select {
				case <-time.After(15 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
				writeListPartsXML(w, "my-bucket", "seg/slow.bin", "u-slow", false, "", 1)
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		s3fs.cleanupMaxAttempts = 50
		s3fs.cleanupBaseBackoff = 10 * time.Millisecond
		s3fs.cleanupMaxBackoff = 20 * time.Millisecond

		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
		defer cancel()

		stats, err := s3fs.AbortIncompleteUploadsWithStats(ctx, "seg/", 24*time.Hour)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded", err)
		}
		if stats.Failed != 1 || stats.Aborted != 0 {
			t.Fatalf("stats = %+v, want {Aborted:0 Failed:1}", stats)
		}
	})

	t.Run("per_session_timeout_bounds_stuck_upload_without_starving_next", func(t *testing.T) {
		uploadsXML := fmt.Sprintf(
			`<Upload><Key>seg/stuck.bin</Key><UploadId>u-stuck</UploadId><Initiated>%s</Initiated></Upload>`+
				`<Upload><Key>seg/ok.bin</Key><UploadId>u-ok</UploadId><Initiated>%s</Initiated></Upload>`,
			oldTime, oldTime,
		)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				writeListUploadsXML(w, "my-bucket", false, "", "", uploadsXML)
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				if q.Get("uploadId") == "u-stuck" {
					select {
					case <-time.After(15 * time.Millisecond):
					case <-r.Context().Done():
						return
					}
					writeListPartsXML(w, "my-bucket", "seg/stuck.bin", "u-stuck", false, "", 1)
					return
				}
				writeListPartsXML(w, "my-bucket", "seg/ok.bin", "u-ok", false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		s3fs.cleanupMaxAttempts = 50
		s3fs.cleanupSessionTimeout = 35 * time.Millisecond

		stats, err := s3fs.AbortIncompleteUploadsWithStats(context.Background(), "seg/", 24*time.Hour)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want context.DeadlineExceeded from per-session timeout", err)
		}
		if stats.Aborted != 1 || stats.Failed != 1 {
			t.Fatalf("stats = %+v, want {Aborted:1 Failed:1}", stats)
		}
	})

	t.Run("context_cancellation_mid_sweep_stops_cleanly", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var (
			listCalls  atomic.Int32
			abortCalls atomic.Int32
		)
		page1XML := fmt.Sprintf(`<Upload><Key>seg/1.bin</Key><UploadId>u-1</UploadId><Initiated>%s</Initiated></Upload>`, oldTime)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			q := r.URL.Query()
			switch {
			case r.Method == http.MethodGet && q.Has("uploads"):
				if listCalls.Add(1) == 1 {
					writeListUploadsXML(w, "my-bucket", true, "seg/1.bin", "u-1", page1XML)
					return
				}
				// Cancel mid-sweep when fetching page 2 after page 1 finished cleanly.
				cancel()
				<-r.Context().Done()
			case r.Method == http.MethodDelete && q.Has("uploadId"):
				abortCalls.Add(1)
				w.WriteHeader(http.StatusNoContent)
			case r.Method == http.MethodGet && q.Has("uploadId"):
				writeListPartsXML(w, "my-bucket", strings.TrimPrefix(r.URL.Path, "/my-bucket/"), q.Get("uploadId"), false, "")
			default:
				w.WriteHeader(http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		s3fs := newTestCleanupFS(t, "my-bucket", srv.URL, fixedNow)
		stats, err := s3fs.AbortIncompleteUploadsWithStats(ctx, "seg/", 24*time.Hour)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v, want context.Canceled", err)
		}
		if stats.Aborted != 1 || stats.Failed != 0 {
			t.Fatalf("stats = %+v, want {Aborted:1 Failed:0}", stats)
		}
		if abortCalls.Load() != 1 {
			t.Fatalf("abortCalls = %d, want 1 (should stop cleanly on mid-sweep cancel)", abortCalls.Load())
		}
	})
}
