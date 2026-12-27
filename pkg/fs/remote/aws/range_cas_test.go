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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
)

type trackedReadCloser struct {
	r      io.Reader
	closed atomic.Bool
}

func (t *trackedReadCloser) Read(p []byte) (int, error) {
	return t.r.Read(p)
}

func (t *trackedReadCloser) Close() error {
	t.closed.Store(true)
	return nil
}

func TestS3FSDownloadRange(t *testing.T) {
	setUploadTestAWSEnv(t)

	t.Run("exact_range_header_and_clamped_tail_read", func(t *testing.T) {
		objectData := []byte("0123456789abcdefghijklmnopqrstuvwxyz")
		var gotRanges []string

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rangeHdr := r.Header.Get("Range")
			gotRanges = append(gotRanges, rangeHdr)
			spec := strings.TrimPrefix(rangeHdr, "bytes=")
			startStr, endStr, _ := strings.Cut(spec, "-")
			start, _ := strconv.ParseInt(startStr, 10, 64)
			end, _ := strconv.ParseInt(endStr, 10, 64)
			if start >= int64(len(objectData)) {
				w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
				return
			}
			if end >= int64(len(objectData)) {
				end = int64(len(objectData)) - 1
			}
			slice := objectData[start : end+1]
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(objectData)))
			w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(slice)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		rr, ok := fs.(remote.RangeReaderFS)
		if !ok {
			t.Fatal("s3FS does not implement remote.RangeReaderFS")
		}

		// Middle range read.
		rc, err := rr.DownloadRange(context.Background(), "part.bin", 10, 6)
		if err != nil {
			t.Fatalf("DownloadRange middle failed: %v", err)
		}
		got, err := io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll middle failed: %v", err)
		}
		if string(got) != "abcdef" {
			t.Fatalf("middle range = %q, want %q", got, "abcdef")
		}

		// Clamped tail read where offset+length > total object length.
		rc, err = rr.DownloadRange(context.Background(), "part.bin", 32, 100)
		if err != nil {
			t.Fatalf("DownloadRange tail failed: %v", err)
		}
		got, err = io.ReadAll(rc)
		_ = rc.Close()
		if err != nil {
			t.Fatalf("ReadAll tail failed: %v", err)
		}
		if string(got) != "wxyz" {
			t.Fatalf("tail range = %q, want %q", got, "wxyz")
		}

		if len(gotRanges) != 2 || gotRanges[0] != "bytes=10-15" || gotRanges[1] != "bytes=32-131" {
			t.Fatalf("Range headers = %v, want [bytes=10-15 bytes=32-131]", gotRanges)
		}
	})

	t.Run("invalid_offset_or_length_rejected_without_http", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		rr := fs.(remote.RangeReaderFS)
		for _, tc := range []struct {
			offset int64
			length int64
		}{
			{offset: -1, length: 10},
			{offset: 0, length: 0},
			{offset: 0, length: -5},
		} {
			if _, err := rr.DownloadRange(context.Background(), "part.bin", tc.offset, tc.length); err == nil {
				t.Fatalf("DownloadRange(%d, %d) succeeded, want error", tc.offset, tc.length)
			}
		}
		if calls.Load() != 0 {
			t.Fatalf("HTTP calls = %d, want 0", calls.Load())
		}
	})

	t.Run("http_416_maps_to_err_invalid_range", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
			_, _ = io.WriteString(w, `<Error><Code>InvalidRange</Code><Message>The requested range is not satisfiable</Message></Error>`)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		_, err = fs.(remote.RangeReaderFS).DownloadRange(context.Background(), "part.bin", 9999, 16)
		if !errors.Is(err, remote.ErrInvalidRange) {
			t.Fatalf("err = %v, want remote.ErrInvalidRange", err)
		}
	})

	t.Run("proxy_200_without_content_range_on_nonzero_offset_rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, "0123456789")
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		_, err = fs.(remote.RangeReaderFS).DownloadRange(context.Background(), "part.bin", 5, 10)
		if err == nil || !strings.Contains(err.Error(), "Content-Range") {
			t.Fatalf("err = %v, want missing Content-Range error", err)
		}
	})

	t.Run("content_range_start_mismatch_rejected", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Range", "bytes 0-9/100")
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "0123456789")
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		_, err = fs.(remote.RangeReaderFS).DownloadRange(context.Background(), "part.bin", 5, 10)
		if err == nil || !strings.Contains(err.Error(), "Content-Range") {
			t.Fatalf("err = %v, want Content-Range mismatch error", err)
		}
	})

	t.Run("truncated_body_returns_err_unexpected_eof", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Range", "bytes 4-13/20")
			w.Header().Set("Content-Length", "10")
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "abcd")
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, hijErr := hj.Hijack(); hijErr == nil {
					_ = conn.Close()
				}
			}
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		rc, err := fs.(remote.RangeReaderFS).DownloadRange(context.Background(), "part.bin", 4, 10)
		if err != nil {
			t.Fatalf("DownloadRange failed: %v", err)
		}
		defer rc.Close()

		_, readErr := io.ReadAll(rc)
		if !errors.Is(readErr, io.ErrUnexpectedEOF) {
			t.Fatalf("ReadAll err = %v, want io.ErrUnexpectedEOF", readErr)
		}

		// Also verify exactLengthReadCloser directly when underlying reader returns plain io.EOF early.
		inner := &trackedReadCloser{r: strings.NewReader("abc")}
		exact := &exactLengthReadCloser{rc: inner, expected: 8}
		_, exactErr := io.ReadAll(exact)
		if !errors.Is(exactErr, io.ErrUnexpectedEOF) {
			t.Fatalf("exactLengthReadCloser err = %v, want io.ErrUnexpectedEOF", exactErr)
		}
		_ = exact.Close()
		if !inner.closed.Load() {
			t.Fatal("expected exactLengthReadCloser.Close to close underlying ReadCloser")
		}
	})
}

func TestS3FSUploadIfMatch(t *testing.T) {
	setUploadTestAWSEnv(t)

	t.Run("matching_quoted_and_unquoted_etag_succeeds", func(t *testing.T) {
		var (
			currentETag = `"etag-v1"`
			currentBody = []byte(`{"epoch":1}`)
			gotIfMatch  []string
		)

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			ifMatch := r.Header.Get("If-Match")
			gotIfMatch = append(gotIfMatch, ifMatch)
			if ifMatch != currentETag {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusPreconditionFailed)
				_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>ETag mismatch</Message></Error>`)
				return
			}
			currentBody = body
			currentETag = fmt.Sprintf(`"etag-v%d"`, len(gotIfMatch)+1)
			w.Header().Set("ETag", currentETag)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		updater, ok := fs.(remote.ConditionalUpdater)
		if !ok {
			t.Fatal("s3FS does not implement remote.ConditionalUpdater")
		}

		// Unquoted ETag is normalized to double-quoted.
		info, err := updater.UploadIfMatch(context.Background(), "manifests/CURRENT", bytes.NewReader([]byte(`{"epoch":2}`)), "etag-v1")
		if err != nil {
			t.Fatalf("UploadIfMatch unquoted failed: %v", err)
		}
		if info.ETag != `"etag-v2"` {
			t.Fatalf("info.ETag = %q, want %q", info.ETag, `"etag-v2"`)
		}

		// Quoted ETag is preserved as-is.
		info, err = updater.UploadIfMatch(context.Background(), "manifests/CURRENT", bytes.NewReader([]byte(`{"epoch":3}`)), `"etag-v2"`)
		if err != nil {
			t.Fatalf("UploadIfMatch quoted failed: %v", err)
		}
		if info.ETag != `"etag-v3"` {
			t.Fatalf("info.ETag = %q, want %q", info.ETag, `"etag-v3"`)
		}
		if string(currentBody) != `{"epoch":3}` {
			t.Fatalf("stored body = %q, want epoch 3", currentBody)
		}
		if len(gotIfMatch) != 2 || gotIfMatch[0] != `"etag-v1"` || gotIfMatch[1] != `"etag-v2"` {
			t.Fatalf("If-Match headers = %v, want [\"etag-v1\" \"etag-v2\"]", gotIfMatch)
		}
	})

	t.Run("412_maps_to_err_precondition_failed_and_not_already_exists", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusPreconditionFailed)
			_, _ = io.WriteString(w, `<Error><Code>PreconditionFailed</Code><Message>ETag mismatch</Message></Error>`)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		_, err = fs.(remote.ConditionalUpdater).UploadIfMatch(context.Background(), "manifests/CURRENT", strings.NewReader("v2"), `"stale"`)
		if !errors.Is(err, remote.ErrPreconditionFailed) {
			t.Fatalf("UploadIfMatch err = %v, want remote.ErrPreconditionFailed", err)
		}
		if errors.Is(err, remote.ErrAlreadyExists) {
			t.Fatalf("UploadIfMatch err = %v must not match remote.ErrAlreadyExists", err)
		}

		// Verify UploadIfNotExists still maps 412 -> remote.ErrAlreadyExists (and NOT ErrPreconditionFailed).
		err = fs.(remote.ConditionalUploader).UploadIfNotExists(context.Background(), "manifests/snap-1.snp", strings.NewReader("{}"))
		if !errors.Is(err, remote.ErrAlreadyExists) {
			t.Fatalf("UploadIfNotExists err = %v, want remote.ErrAlreadyExists", err)
		}
		if errors.Is(err, remote.ErrPreconditionFailed) {
			t.Fatalf("UploadIfNotExists err = %v must not match remote.ErrPreconditionFailed", err)
		}
	})

	t.Run("empty_etag_rejected_without_http", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		fs, err := NewFSWithContext(context.Background(), "my-bucket/seg-1", &config2.FsConfig{
			S3: &config2.S3Config{Endpoint: srv.URL, UsePathStyle: true},
		})
		if err != nil {
			t.Fatalf("NewFSWithContext failed: %v", err)
		}
		defer fs.Close()

		updater := fs.(remote.ConditionalUpdater)
		for _, etag := range []string{"", "   ", `""`, `  ""  `} {
			if _, err := updater.UploadIfMatch(context.Background(), "manifests/CURRENT", strings.NewReader("data"), etag); err == nil {
				t.Fatalf("UploadIfMatch(etag=%q) succeeded, want error", etag)
			}
		}
		if calls.Load() != 0 {
			t.Fatalf("HTTP calls = %d, want 0", calls.Load())
		}
	})
}
