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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
)

type diskBackpressureGuard struct {
	watermarks *storage.DiskWatermarks
	path       string
}

func (g *diskBackpressureGuard) check() error {
	if g == nil || g.watermarks == nil || g.path == "" {
		return nil
	}
	if g.watermarks.RejectIngestion(g.path) {
		return status.Errorf(codes.ResourceExhausted, "local disk free space below %.0f%% on %s", g.watermarks.IngestionRejectFreePercent, g.path)
	}
	return nil
}
