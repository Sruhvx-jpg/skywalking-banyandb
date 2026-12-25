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
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

func TestIsQuotaExceeded(t *testing.T) {
	httpErr := func(status int, inner error) error {
		return &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: status}},
			Err:      inner,
		}
	}

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "plain_error", err: errors.New("boom"), want: false},
		{name: "http_507", err: httpErr(http.StatusInsufficientStorage, errors.New("full")), want: true},
		{name: "http_503_throttling", err: httpErr(http.StatusServiceUnavailable, &smithy.GenericAPIError{Code: "SlowDown"}), want: false},
		{name: "ceph_quota_exceeded", err: fmt.Errorf("put failed: %w", &smithy.GenericAPIError{Code: "QuotaExceeded"}), want: true},
		{name: "minio_bucket_quota", err: &smithy.GenericAPIError{Code: "BucketQuotaExceeded"}, want: true},
		{name: "minio_storage_full", err: &smithy.GenericAPIError{Code: "XMinioStorageFull"}, want: true},
		{name: "access_denied", err: &smithy.GenericAPIError{Code: "AccessDenied"}, want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := isQuotaExceeded(tc.err); got != tc.want {
				t.Fatalf("isQuotaExceeded(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestNewS3Retryer(t *testing.T) {
	r := newS3Retryer()

	quota507 := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusInsufficientStorage}},
		Err:      &smithy.GenericAPIError{Code: "XMinioStorageFull"},
	}
	if r.IsErrorRetryable(quota507) {
		t.Fatal("507 quota error should not be retryable")
	}

	quotaCode := &smithy.GenericAPIError{Code: "QuotaExceeded"}
	if r.IsErrorRetryable(quotaCode) {
		t.Fatal("QuotaExceeded should not be retryable")
	}

	slowDown := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}},
		Err:      &smithy.GenericAPIError{Code: "SlowDown"},
	}
	if !r.IsErrorRetryable(slowDown) {
		t.Fatal("503 SlowDown should remain retryable")
	}
}

func TestWrapS3Error(t *testing.T) {
	if err := wrapS3Error(nil); err != nil {
		t.Fatalf("wrapS3Error(nil) = %v, want nil", err)
	}

	quotaErr := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusInsufficientStorage}},
		Err:      &smithy.GenericAPIError{Code: "XMinioStorageFull"},
	}
	if got := wrapS3Error(quotaErr); !errors.Is(got, remote.ErrQuotaExceeded) {
		t.Fatalf("wrapS3Error(507) = %v, want remote.ErrQuotaExceeded", got)
	}

	precondErr := &smithyhttp.ResponseError{
		Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusPreconditionFailed}},
		Err:      &smithy.GenericAPIError{Code: "PreconditionFailed"},
	}
	if got := wrapS3Error(precondErr); !errors.Is(got, remote.ErrAlreadyExists) {
		t.Fatalf("wrapS3Error(412) = %v, want remote.ErrAlreadyExists", got)
	}

	otherErr := &smithy.GenericAPIError{Code: "AccessDenied"}
	if got := wrapS3Error(otherErr); !errors.Is(got, otherErr) || errors.Is(got, remote.ErrQuotaExceeded) || errors.Is(got, remote.ErrAlreadyExists) {
		t.Fatalf("wrapS3Error(AccessDenied) = %v, want original unwrapped error", got)
	}
}
