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
	"net/http"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
)

type spyCounter struct {
	total float64
}

func (s *spyCounter) Inc(delta float64, _ ...string) { s.total += delta }
func (s *spyCounter) Delete(...string) bool          { return true }

type spyGauge struct {
	val float64
}

func (s *spyGauge) Set(v float64, _ ...string)     { s.val = v }
func (s *spyGauge) Add(delta float64, _ ...string) { s.val += delta }
func (s *spyGauge) Delete(...string) bool          { return true }

var (
	_ meter.Counter = (*spyCounter)(nil)
	_ meter.Gauge   = (*spyGauge)(nil)
)

func TestCloudTransferMonitor(t *testing.T) {
	now := time.Unix(1741764000, 0)
	slaCounter := &spyCounter{}
	quotaCounter := &spyCounter{}
	pendingGauge := &spyGauge{}
	oldestGauge := &spyGauge{}
	diskGauge := &spyGauge{}

	metrics := &cloudOffloadMetrics{
		pendingUploadBytes:          pendingGauge,
		oldestPendingSegmentSeconds: oldestGauge,
		localDiskFreeBytes:          diskGauge,
		uploadSLABreachTotal:        slaCounter,
		remoteQuotaExceededTotal:    quotaCounter,
	}

	t.Run("low_speed_tripwire_requires_30s_sustained", func(t *testing.T) {
		m := newCloudTransferMonitor(metrics, logger.GetLogger("test"))
		m.now = func() time.Time { return now }

		// 1 MB in 1s (< 2 MB/s): starts timer, does not warn immediately.
		lowWarn, _ := m.recordUpload("b1", "g1", 1024*1024, time.Second, nil)
		require.False(t, lowWarn)

		// 29s later: still under 30s window.
		now = now.Add(29 * time.Second)
		lowWarn, _ = m.recordUpload("b1", "g1", 1024*1024, time.Second, nil)
		require.False(t, lowWarn)

		// 30s elapsed: tripwire fires.
		now = now.Add(time.Second)
		lowWarn, _ = m.recordUpload("b1", "g1", 1024*1024, time.Second, nil)
		require.True(t, lowWarn)

		// Speed recovers (4 MB/s): resets tripwire.
		now = now.Add(time.Second)
		lowWarn, _ = m.recordUpload("b1", "g1", 4*1024*1024, time.Second, nil)
		require.False(t, lowWarn)
	})

	t.Run("throttle_ratio_exceeds_5_percent_on_503_and_429", func(t *testing.T) {
		m := newCloudTransferMonitor(metrics, logger.GetLogger("test"))
		m.now = func() time.Time { return now }

		for range 19 {
			_, throttleWarn := m.recordUpload("b1", "g1", 4*1024*1024, time.Second, nil)
			require.False(t, throttleWarn)
		}
		err503 := &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}},
			Err:      &smithy.GenericAPIError{Code: "SlowDown"},
		}
		// 1/20 = 5.0% (not > 5%).
		_, throttleWarn := m.recordUpload("b1", "g1", 0, time.Second, err503)
		require.False(t, throttleWarn)

		// 2/21 = 9.5% (> 5%) -> triggers warning.
		err429 := &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusTooManyRequests}},
			Err:      &smithy.GenericAPIError{Code: "Throttling"},
		}
		_, throttleWarn = m.recordUpload("b1", "g1", 0, time.Second, err429)
		require.True(t, throttleWarn)
	})

	t.Run("quota_cooldown_and_sla_breach_and_backlog_meters", func(t *testing.T) {
		m := newCloudTransferMonitor(metrics, logger.GetLogger("test"))
		m.now = func() time.Time { return now }
		m.quotaCooldown = time.Minute

		require.NoError(t, m.checkCooldown("b1", "g1"))
		m.recordUpload("b1", "g1", 0, time.Second, remote.ErrQuotaExceeded)
		require.Equal(t, float64(1), quotaCounter.total)
		require.ErrorIs(t, m.checkCooldown("b1", "g1"), remote.ErrQuotaExceeded)

		// Different group unaffected.
		require.NoError(t, m.checkCooldown("b1", "g2"))

		// Cooldown expires after 1 minute.
		now = now.Add(time.Minute)
		require.NoError(t, m.checkCooldown("b1", "g1"))

		// SLA breach check.
		require.False(t, m.recordSegmentSLA("g1", time.Hour, 24*time.Hour))
		require.Equal(t, float64(0), slaCounter.total)
		require.True(t, m.recordSegmentSLA("g1", 25*time.Hour, 24*time.Hour))
		require.Equal(t, float64(1), slaCounter.total)

		// Backlog gauges.
		m.recordBacklog("g1", "/data", 2048, 90.5, 4096)
		require.Equal(t, float64(2048), pendingGauge.val)
		require.Equal(t, 90.5, oldestGauge.val)
		require.Equal(t, float64(4096), diskGauge.val)
	})
}
