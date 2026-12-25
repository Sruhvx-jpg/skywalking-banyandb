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

package grpc

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
)

func TestDiskBackpressureGuard(t *testing.T) {
	t.Run("nil_or_healthy_allows_writes", func(t *testing.T) {
		var nilGuard *diskBackpressureGuard
		require.NoError(t, nilGuard.check())

		healthy := &diskBackpressureGuard{
			path: "/data",
			watermarks: storage.NewDiskWatermarks().WithUsageFunc(func(string) (storage.DiskUsageStats, error) {
				return storage.DiskUsageStats{TotalBytes: 1000, FreeBytes: 500}, nil
			}),
		}
		require.NoError(t, healthy.check())
	})

	t.Run("below_5pct_rejects_with_resource_exhausted_across_write_services", func(t *testing.T) {
		lowDisk := &diskBackpressureGuard{
			path: "/data",
			watermarks: storage.NewDiskWatermarks().WithUsageFunc(func(string) (storage.DiskUsageStats, error) {
				return storage.DiskUsageStats{TotalBytes: 1000, FreeBytes: 40}, nil
			}),
		}

		ms := &measureService{diskGuard: lowDisk}
		err := ms.Write(nil)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))

		ss := &streamService{diskGuard: lowDisk}
		err = ss.Write(nil)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))

		ts := &traceService{diskGuard: lowDisk}
		err = ts.Write(nil)
		require.Equal(t, codes.ResourceExhausted, status.Code(err))
	})
}
