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
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

const (
	defaultCleanupMaxAttempts    = 5
	defaultCleanupBaseBackoff    = 100 * time.Millisecond
	defaultCleanupMaxBackoff     = 2 * time.Second
	defaultCleanupSessionTimeout = 30 * time.Second

	cleanupRequiredIAMActions = "s3:ListBucketMultipartUploads, s3:AbortMultipartUpload, s3:ListMultipartUploadParts"
)

var (
	_ remote.IncompleteUploadCleaner      = (*s3FS)(nil)
	_ remote.IncompleteUploadStatsCleaner = (*s3FS)(nil)
)

// AbortIncompleteUploads aborts abandoned multipart uploads older than olderThan under prefix.
func (s *s3FS) AbortIncompleteUploads(ctx context.Context, prefix string, olderThan time.Duration) error {
	_, err := s.AbortIncompleteUploadsWithStats(ctx, prefix, olderThan)
	return err
}

// AbortIncompleteUploadsWithStats aborts abandoned multipart uploads older than olderThan under prefix,
// verifies part reclamation via paginated ListParts, and returns per-sweep abort/failure counts.
func (s *s3FS) AbortIncompleteUploadsWithStats(
	ctx context.Context,
	prefix string,
	olderThan time.Duration,
) (remote.IncompleteUploadCleanupStats, error) {
	if olderThan < 0 {
		return remote.IncompleteUploadCleanupStats{}, fmt.Errorf("olderThan must be non-negative: %s", olderThan)
	}

	sweepStart := s.nowTime()
	var cutoff time.Time
	if olderThan > 0 {
		cutoff = sweepStart.Add(-olderThan)
	}
	fullPrefix := s.getPrefixPath(prefix)

	var (
		stats     remote.IncompleteUploadCleanupStats
		sweepErrs []error
	)

	listedCount, err := s.sweepMultipartUploads(ctx, fullPrefix, fullPrefix, olderThan, cutoff, &stats, &sweepErrs)
	if err != nil {
		return stats, err
	}
	// Some S3-compatible backends (notably MinIO) evaluate ListMultipartUploads prefix by exact object key
	// and return 0 results for directory prefixes. Fall back to an unprefixed listing with strict
	// client-side prefix filtering so trailing-slash isolation (e.g. node-1/ vs node-10/) stays exact.
	if fullPrefix != "" && listedCount == 0 && len(sweepErrs) == 0 {
		if _, err = s.sweepMultipartUploads(ctx, "", fullPrefix, olderThan, cutoff, &stats, &sweepErrs); err != nil {
			return stats, err
		}
	}

	return stats, errors.Join(sweepErrs...)
}

func (s *s3FS) sweepMultipartUploads(
	ctx context.Context,
	queryPrefix string,
	matchPrefix string,
	olderThan time.Duration,
	cutoff time.Time,
	stats *remote.IncompleteUploadCleanupStats,
	sweepErrs *[]error,
) (int, error) {
	var prefixPtr *string
	if queryPrefix != "" {
		prefixPtr = aws.String(queryPrefix)
	}

	var (
		listedCount    int
		keyMarker      string
		uploadIDMarker string
	)

	for {
		if err := ctx.Err(); err != nil {
			*sweepErrs = append(*sweepErrs, err)
			return listedCount, errors.Join(*sweepErrs...)
		}

		out, err := s.listMultipartUploadsPage(ctx, prefixPtr, keyMarker, uploadIDMarker)
		if err != nil {
			if isAccessDenied(err) {
				stats.Failed++
				*sweepErrs = append(*sweepErrs, s.permissionDeniedErr("s3:ListBucketMultipartUploads", err))
				return listedCount, errors.Join(*sweepErrs...)
			}
			*sweepErrs = append(*sweepErrs, s.handleError("ListMultipartUploads", err))
			return listedCount, errors.Join(*sweepErrs...)
		}
		_ = s.handleError("ListMultipartUploads", nil)

		listedCount += len(out.Uploads)
		stop, pageErr := s.sweepUploadsPage(ctx, out.Uploads, matchPrefix, olderThan, cutoff, stats, sweepErrs)
		if stop {
			if pageErr != nil {
				*sweepErrs = append(*sweepErrs, pageErr)
			}
			return listedCount, errors.Join(*sweepErrs...)
		}

		if !aws.ToBool(out.IsTruncated) {
			break
		}
		nextKey := aws.ToString(out.NextKeyMarker)
		nextUploadID := aws.ToString(out.NextUploadIdMarker)
		if (nextKey == "" && nextUploadID == "") || (nextKey == keyMarker && nextUploadID == uploadIDMarker) {
			*sweepErrs = append(*sweepErrs, fmt.Errorf(
				"s3 ListMultipartUploads pagination markers did not advance (key=%q, upload_id=%q)",
				nextKey, nextUploadID,
			))
			return listedCount, errors.Join(*sweepErrs...)
		}
		keyMarker = nextKey
		uploadIDMarker = nextUploadID
	}

	return listedCount, nil
}

func (s *s3FS) listMultipartUploadsPage(
	ctx context.Context,
	prefixPtr *string,
	keyMarker string,
	uploadIDMarker string,
) (*s3.ListMultipartUploadsOutput, error) {
	input := &s3.ListMultipartUploadsInput{
		Bucket: aws.String(s.bucket),
		Prefix: prefixPtr,
	}
	if keyMarker != "" {
		input.KeyMarker = aws.String(keyMarker)
	}
	if uploadIDMarker != "" {
		input.UploadIdMarker = aws.String(uploadIDMarker)
	}
	return s.client.ListMultipartUploads(ctx, input)
}

func (s *s3FS) sweepUploadsPage(
	ctx context.Context,
	uploads []types.MultipartUpload,
	matchPrefix string,
	olderThan time.Duration,
	cutoff time.Time,
	stats *remote.IncompleteUploadCleanupStats,
	sweepErrs *[]error,
) (bool, error) {
	for _, upload := range uploads {
		key := aws.ToString(upload.Key)
		if matchPrefix != "" && !strings.HasPrefix(key, matchPrefix) {
			continue
		}
		if !shouldAbortUpload(upload, olderThan, cutoff) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return true, err
		}

		uploadID := aws.ToString(upload.UploadId)
		err := s.abortAndVerifyUpload(ctx, key, uploadID)
		if err == nil {
			stats.Aborted++
			continue
		}

		stats.Failed++
		if errors.Is(err, remote.ErrCleanupPermissionDenied) {
			return true, err
		}
		if ctx.Err() != nil {
			return true, err
		}
		*sweepErrs = append(*sweepErrs, err)
	}
	return false, nil
}

func (s *s3FS) abortAndVerifyUpload(ctx context.Context, key, uploadID string) error {
	sessionCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		sessionCtx, cancel = context.WithTimeout(ctx, s.sessionCleanupTimeout())
		defer cancel()
	}

	maxAttempts := s.maxCleanupAttempts()
	var lastErr error

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := sessionCtx.Err(); err != nil {
			if lastErr != nil {
				return fmt.Errorf("abort multipart upload %q (%s): %w: %w", key, uploadID, err, lastErr)
			}
			return fmt.Errorf("abort multipart upload %q (%s): %w", key, uploadID, err)
		}

		done, retryErr, fatalErr := s.tryAbortAndVerifyOnce(sessionCtx, key, uploadID)
		if fatalErr != nil {
			return fatalErr
		}
		if done {
			return nil
		}

		lastErr = retryErr
		if err := sessionCtx.Err(); err != nil {
			return fmt.Errorf("abort multipart upload %q (%s): %w: %w", key, uploadID, err, lastErr)
		}
		if attempt+1 >= maxAttempts {
			break
		}
		if sleepErr := s.sleepCleanupBackoff(sessionCtx, attempt); sleepErr != nil {
			return fmt.Errorf("abort multipart upload %q (%s): %w: %w", key, uploadID, sleepErr, lastErr)
		}
	}

	if lastErr != nil {
		return fmt.Errorf("multipart upload %q (%s) cleanup exhausted %d attempt(s): %w", key, uploadID, maxAttempts, lastErr)
	}
	return fmt.Errorf("multipart upload %q (%s) cleanup exhausted %d attempt(s)", key, uploadID, maxAttempts)
}

func (s *s3FS) tryAbortAndVerifyOnce(ctx context.Context, key, uploadID string) (done bool, retryErr, fatalErr error) {
	_, err := s.client.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(key),
		UploadId: aws.String(uploadID),
	})
	if err != nil {
		if isAccessDenied(err) {
			return false, nil, s.permissionDeniedErr("s3:AbortMultipartUpload", err)
		}
		if isNoSuchUpload(err) {
			_ = s.handleError("AbortMultipartUpload", nil)
			return true, nil, nil
		}
		return false, s.handleError("AbortMultipartUpload", err), nil
	}
	_ = s.handleError("AbortMultipartUpload", nil)

	remainingParts, err := s.countRemainingParts(ctx, key, uploadID)
	if err != nil {
		if isAccessDenied(err) {
			return false, nil, s.permissionDeniedErr("s3:ListMultipartUploadParts", err)
		}
		if isNoSuchUpload(err) {
			_ = s.handleError("ListParts", nil)
			return true, nil, nil
		}
		return false, s.handleError("ListParts", err), nil
	}
	_ = s.handleError("ListParts", nil)

	if remainingParts == 0 {
		return true, nil, nil
	}
	return false, fmt.Errorf("multipart upload %q (%s) still has %d part(s) after abort", key, uploadID, remainingParts), nil
}

func (s *s3FS) countRemainingParts(ctx context.Context, key, uploadID string) (int, error) {
	var (
		partMarker string
		totalParts int
	)

	for {
		input := &s3.ListPartsInput{
			Bucket:   aws.String(s.bucket),
			Key:      aws.String(key),
			UploadId: aws.String(uploadID),
		}
		if partMarker != "" {
			input.PartNumberMarker = aws.String(partMarker)
		}

		out, err := s.client.ListParts(ctx, input)
		if err != nil {
			return 0, err
		}
		totalParts += len(out.Parts)

		if !aws.ToBool(out.IsTruncated) {
			return totalParts, nil
		}
		nextMarker := aws.ToString(out.NextPartNumberMarker)
		if nextMarker == "" || nextMarker == partMarker {
			return 0, fmt.Errorf("s3 ListParts pagination marker did not advance for %q (%s): marker=%q", key, uploadID, nextMarker)
		}
		partMarker = nextMarker
	}
}

func shouldAbortUpload(upload types.MultipartUpload, olderThan time.Duration, cutoff time.Time) bool {
	if aws.ToString(upload.Key) == "" || aws.ToString(upload.UploadId) == "" {
		return false
	}
	// When olderThan == 0, abort unconditionally without comparing Initiated against now()
	// so future-skewed S3/MinIO timestamps (NTP clock skew) never skip a just-crashed MPU.
	if olderThan == 0 {
		return true
	}
	if upload.Initiated == nil {
		return false
	}
	return upload.Initiated.Before(cutoff)
}

func (s *s3FS) permissionDeniedErr(action string, err error) error {
	return fmt.Errorf("%w: %s denied on bucket %q (required IAM actions: %s): %w",
		remote.ErrCleanupPermissionDenied, action, s.bucket, cleanupRequiredIAMActions, err)
}

func (s *s3FS) nowTime() time.Time {
	if s.now != nil {
		return s.now()
	}
	return time.Now()
}

func (s *s3FS) maxCleanupAttempts() int {
	if s.cleanupMaxAttempts > 0 {
		return s.cleanupMaxAttempts
	}
	return defaultCleanupMaxAttempts
}

func (s *s3FS) baseCleanupBackoff() time.Duration {
	if s.cleanupBaseBackoff > 0 {
		return s.cleanupBaseBackoff
	}
	return defaultCleanupBaseBackoff
}

func (s *s3FS) maxCleanupBackoff() time.Duration {
	if s.cleanupMaxBackoff > 0 {
		return s.cleanupMaxBackoff
	}
	return defaultCleanupMaxBackoff
}

func (s *s3FS) sessionCleanupTimeout() time.Duration {
	if s.cleanupSessionTimeout > 0 {
		return s.cleanupSessionTimeout
	}
	return defaultCleanupSessionTimeout
}

func (s *s3FS) sleepCleanupBackoff(ctx context.Context, attempt int) error {
	delay := fullJitterDelay(s.cleanupBackoffCeiling(attempt))
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (s *s3FS) cleanupBackoffCeiling(attempt int) time.Duration {
	base := s.baseCleanupBackoff()
	maxDelay := s.maxCleanupBackoff()
	if maxDelay < base {
		maxDelay = base
	}
	ceiling := base
	for i := 0; i < attempt && ceiling < maxDelay; i++ {
		if ceiling > maxDelay/2 {
			return maxDelay
		}
		ceiling *= 2
	}
	return ceiling
}

func fullJitterDelay(ceiling time.Duration) time.Duration {
	if ceiling <= 0 {
		return 0
	}
	n, err := rand.Int(rand.Reader, big.NewInt(int64(ceiling)))
	if err != nil {
		return ceiling
	}
	return time.Duration(n.Int64())
}
