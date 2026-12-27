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

// Package aws provides an AWS S3 file system implementation.
package aws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials/stscreds"
	"github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/aws-sdk-go-v2/service/sts"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	config2 "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

// todo: Maybe we can bring in minio, oss
type s3FS struct {
	client                *s3.Client
	transferClient        *transfermanager.Client
	transport             *http.Transport
	l                     *logger.Logger
	now                   func() time.Time
	bucket                string
	basePath              string
	checksumAlgorithm     types.ChecksumAlgorithm
	storageClass          types.StorageClass
	cleanupMaxAttempts    int
	cleanupBaseBackoff    time.Duration
	cleanupMaxBackoff     time.Duration
	cleanupSessionTimeout time.Duration
	rateLimitMu           sync.Mutex
	rateLimited           bool
}

var (
	_ remote.StatFS        = (*s3FS)(nil)
	_ remote.RangeReaderFS = (*s3FS)(nil)
)

// NewFS creates a new instance of the file system for accessing S3 storage.
func NewFS(path string, userConfig *config2.FsConfig) (remote.FS, error) {
	return NewFSWithContext(context.Background(), path, userConfig)
}

// NewFSWithContext creates a new instance of the file system for accessing S3 storage using ctx.
func NewFSWithContext(ctx context.Context, path string, userConfig *config2.FsConfig) (remote.FS, error) {
	bucket, basePath := extractBucketAndBase(path)
	if bucket == "" {
		return nil, fmt.Errorf("bucket name not provided")
	}
	if userConfig == nil {
		return nil, fmt.Errorf("userConfig is nil")
	}
	if userConfig.S3 == nil {
		return nil, fmt.Errorf("S3 config is nil")
	}

	awsCfg, err := loadAWSConfig(ctx, userConfig.S3)
	if err != nil {
		return nil, err
	}

	transport := newS3HTTPTransport()
	client := newS3ClientWithTransport(awsCfg, userConfig.S3, transport)
	fs := &s3FS{
		client:            client,
		transferClient:    newTransferClient(client),
		transport:         transport,
		l:                 logger.GetLogger("remote", "s3"),
		now:               time.Now,
		bucket:            bucket,
		basePath:          basePath,
		checksumAlgorithm: types.ChecksumAlgorithmCrc32c,
	}

	if userConfig.S3.S3ChecksumAlgorithm != "" {
		fs.checksumAlgorithm = types.ChecksumAlgorithm(userConfig.S3.S3ChecksumAlgorithm)
	}
	if userConfig.S3.S3StorageClass != "" {
		fs.storageClass = types.StorageClass(userConfig.S3.S3StorageClass)
	}
	return fs, nil
}

func loadAWSConfig(ctx context.Context, s3Cfg *config2.S3Config) (aws.Config, error) {
	awsCfg, err := config.LoadDefaultConfig(ctx, buildAWSCfgOptions(s3Cfg)...)
	if err != nil {
		return aws.Config{}, fmt.Errorf("load AWS config: %w", err)
	}
	if s3Cfg.Identity != "" {
		stsClient := sts.NewFromConfig(awsCfg)
		awsCfg.Credentials = aws.NewCredentialsCache(
			stscreds.NewAssumeRoleProvider(stsClient, s3Cfg.Identity),
		)
	}
	return awsCfg, nil
}

func newS3HTTPTransport() *http.Transport {
	dialer := &net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          256,
		MaxIdleConnsPerHost:   128,
		MaxConnsPerHost:       256,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 30 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

func newS3Client(awsCfg aws.Config, s3Cfg *config2.S3Config) *s3.Client {
	return newS3ClientWithTransport(awsCfg, s3Cfg, newS3HTTPTransport())
}

func newS3ClientWithTransport(awsCfg aws.Config, s3Cfg *config2.S3Config, tr *http.Transport) *s3.Client {
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.Retryer = newS3Retryer()
		if tr != nil {
			o.HTTPClient = &http.Client{Transport: tr}
		}
		if s3Cfg.Endpoint != "" {
			o.BaseEndpoint = aws.String(s3Cfg.Endpoint)
		}
		if s3Cfg.UsePathStyle {
			o.UsePathStyle = true
		}
	})
}

func buildAWSCfgOptions(s3Config *config2.S3Config) []func(*config.LoadOptions) error {
	opts := []func(*config.LoadOptions) error{
		config.WithClientLogMode(aws.LogRetries),
	}

	if s3Config.S3ProfileName != "" {
		opts = append(opts, config.WithSharedConfigProfile(s3Config.S3ProfileName))
	}
	if s3Config.S3ConfigFilePath != "" {
		opts = append(opts, config.WithSharedConfigFiles([]string{s3Config.S3ConfigFilePath}))
	}
	if s3Config.S3CredentialFilePath != "" {
		opts = append(opts, config.WithSharedCredentialsFiles([]string{s3Config.S3CredentialFilePath}))
	}

	return opts
}

func extractBucketAndBase(path string) (bucket, basePath string) {
	trimmedPath := strings.Trim(path, "/")
	if trimmedPath == "" {
		return "", ""
	}

	parts := strings.SplitN(trimmedPath, "/", 2)
	bucket = parts[0]
	if len(parts) > 1 {
		basePath = parts[1]
	}
	return
}

func (s *s3FS) getFullPath(p string) string {
	if s.basePath == "" {
		return p
	}
	return path.Join(s.basePath, p)
}

// getPrefixPath resolves a listing/sweep prefix while preserving trailing-slash directory
// boundaries so prefixes like ".../replicas/node-1/" never match ".../replicas/node-10/",
// and a non-empty basePath with an empty prefix resolves to "<basePath>/" so "prod" never
// matches "prod-staging/".
func (s *s3FS) getPrefixPath(p string) string {
	trimmed := strings.TrimLeft(p, "/")
	if trimmed == "" {
		if s.basePath == "" {
			return ""
		}
		return strings.TrimRight(s.basePath, "/") + "/"
	}
	full := s.getFullPath(trimmed)
	if strings.HasSuffix(p, "/") && !strings.HasSuffix(full, "/") {
		return full + "/"
	}
	return full
}

func (s *s3FS) logger() *logger.Logger {
	if s.l != nil {
		return s.l
	}
	return logger.GetLogger("remote", "s3")
}

func (s *s3FS) handleError(operation string, err error) error {
	return s.handleErrorWith(operation, err, wrapS3Error)
}

func (s *s3FS) handleCASError(operation string, err error) error {
	return s.handleErrorWith(operation, err, wrapCASUpdateError)
}

func (s *s3FS) handleErrorWith(operation string, err error, wrapFn func(error) error) error {
	if err == nil {
		s.rateLimitMu.Lock()
		s.rateLimited = false
		s.rateLimitMu.Unlock()
		return nil
	}
	wrapped := wrapFn(err)
	statusCode := httpStatusCode(err)
	if isQuotaExceeded(err) {
		s.logger().Error().
			Str("target", s.bucket).
			Str("operation", operation).
			Int("status_code", statusCode).
			Err(wrapped).
			Msg("remote s3 quota exceeded")
		return wrapped
	}
	if isRateLimited(err) {
		s.rateLimitMu.Lock()
		shouldAlert := !s.rateLimited
		s.rateLimited = true
		s.rateLimitMu.Unlock()
		if shouldAlert {
			s.logger().Warn().
				Str("target", s.bucket).
				Str("operation", operation).
				Int("status_code", statusCode).
				Err(wrapped).
				Msg("remote s3 rate-limited")
		}
		return wrapped
	}
	return wrapped
}

func (s *s3FS) Stat(ctx context.Context, path string) (remote.ObjectInfo, error) {
	key := s.getFullPath(path)

	resp, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{
		Bucket:       aws.String(s.bucket),
		Key:          aws.String(key),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return remote.ObjectInfo{}, s.handleError("Stat", err)
	}
	_ = s.handleError("Stat", nil)

	return remote.ObjectInfo{
		Size:           aws.ToInt64(resp.ContentLength),
		ETag:           aws.ToString(resp.ETag),
		ChecksumCRC32C: aws.ToString(resp.ChecksumCRC32C),
	}, nil
}

func (s *s3FS) Download(ctx context.Context, path string) (io.ReadCloser, error) {
	key := s.getFullPath(path)
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:       aws.String(s.bucket),
		Key:          aws.String(key),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return nil, s.handleError("Download", err)
	}
	_ = s.handleError("Download", nil)
	return resp.Body, nil
}

func (s *s3FS) DownloadRange(ctx context.Context, path string, offset, length int64) (io.ReadCloser, error) {
	if offset < 0 || length <= 0 {
		return nil, fmt.Errorf("invalid range: offset=%d length=%d", offset, length)
	}
	if offset > math.MaxInt64-(length-1) {
		return nil, fmt.Errorf("range overflow: offset=%d length=%d", offset, length)
	}

	key := s.getFullPath(path)
	end := offset + length - 1
	resp, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:       aws.String(s.bucket),
		Key:          aws.String(key),
		Range:        aws.String(fmt.Sprintf("bytes=%d-%d", offset, end)),
		ChecksumMode: types.ChecksumModeEnabled,
	})
	if err != nil {
		return nil, s.handleError("DownloadRange", err)
	}
	_ = s.handleError("DownloadRange", nil)

	if resp.Body == nil {
		return nil, fmt.Errorf("empty response body for range request at offset=%d length=%d", offset, length)
	}

	if offset > 0 && resp.ContentRange == nil {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("missing Content-Range header for range request starting at offset %d", offset)
	}
	var rangeSpan int64 = -1
	if resp.ContentRange != nil {
		start, crEnd, parseErr := parseContentRange(*resp.ContentRange)
		if parseErr != nil {
			_ = resp.Body.Close()
			return nil, parseErr
		}
		if start != offset {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("unexpected Content-Range %q: got start %d, want %d", *resp.ContentRange, start, offset)
		}
		rangeSpan = crEnd - start + 1
		if rangeSpan > length {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("unexpected Content-Range %q: span %d exceeds requested length %d", *resp.ContentRange, rangeSpan, length)
		}
	}

	if resp.ContentLength != nil {
		cl := *resp.ContentLength
		if cl < 0 || cl > length {
			_ = resp.Body.Close()
			return nil, fmt.Errorf("unexpected Content-Length %d for requested length %d", cl, length)
		}
		return &exactLengthReadCloser{rc: resp.Body, expected: cl}, nil
	}
	if rangeSpan >= 0 {
		return &exactLengthReadCloser{rc: resp.Body, expected: rangeSpan}, nil
	}
	return resp.Body, nil
}

func parseContentRange(header string) (start, end int64, err error) {
	trimmed := strings.TrimSpace(header)
	if len(trimmed) < len("bytes ") || !strings.EqualFold(trimmed[:len("bytes ")], "bytes ") {
		return 0, 0, fmt.Errorf("invalid Content-Range %q: unsupported unit", header)
	}
	spec := strings.TrimSpace(trimmed[len("bytes "):])
	rangePart, totalPart, ok := strings.Cut(spec, "/")
	if !ok {
		return 0, 0, fmt.Errorf("invalid Content-Range %q: missing '/'", header)
	}
	startStr, endStr, ok := strings.Cut(rangePart, "-")
	if !ok {
		return 0, 0, fmt.Errorf("invalid Content-Range %q: missing '-'", header)
	}
	start, err = strconv.ParseInt(startStr, 10, 64)
	if err != nil || start < 0 {
		return 0, 0, fmt.Errorf("invalid Content-Range %q: invalid start %q", header, startStr)
	}
	end, err = strconv.ParseInt(endStr, 10, 64)
	if err != nil || end < start {
		return 0, 0, fmt.Errorf("invalid Content-Range %q: invalid end %q", header, endStr)
	}
	if totalPart != "*" {
		total, parseErr := strconv.ParseInt(totalPart, 10, 64)
		if parseErr != nil || total <= end {
			return 0, 0, fmt.Errorf("invalid Content-Range %q: invalid total %q", header, totalPart)
		}
	}
	return start, end, nil
}

type exactLengthReadCloser struct {
	rc       io.ReadCloser
	expected int64
	read     int64
}

func (e *exactLengthReadCloser) Read(p []byte) (int, error) {
	n, err := e.rc.Read(p)
	e.read += int64(n)
	if errors.Is(err, io.EOF) && e.read < e.expected {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

func (e *exactLengthReadCloser) Close() error {
	return e.rc.Close()
}

func (s *s3FS) List(ctx context.Context, prefix string) ([]string, error) {
	fullPrefix := s.getPrefixPath(prefix)
	var files []string

	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
	}
	if fullPrefix != "" {
		input.Prefix = aws.String(fullPrefix)
	}
	paginator := s3.NewListObjectsV2Paginator(s.client, input)

	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return nil, s.handleError("List", err)
		}

		for _, obj := range page.Contents {
			key := *obj.Key
			if s.basePath != "" {
				key = strings.TrimPrefix(key, s.basePath+"/")
			}
			files = append(files, key)
		}
	}
	_ = s.handleError("List", nil)
	return files, nil
}

func (s *s3FS) Delete(ctx context.Context, path string) error {
	key := s.getFullPath(path)
	_, err := s.client.DeleteObject(ctx, &s3.DeleteObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})
	return s.handleError("Delete", err)
}

func (s *s3FS) Close() error {
	if s.transport != nil {
		s.transport.CloseIdleConnections()
	}
	return nil
}
