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
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
)

type lifecycleLogRecord struct {
	fields map[string]any
	module string
	level  zerolog.Level
}

type lifecycleLogSink struct {
	records []lifecycleLogRecord
	mu      sync.Mutex
}

func (s *lifecycleLogSink) Admit(level zerolog.Level, module string, line []byte) {
	var fields map[string]any
	_ = json.Unmarshal(line, &fields)
	s.mu.Lock()
	s.records = append(s.records, lifecycleLogRecord{module: module, level: level, fields: fields})
	s.mu.Unlock()
}

func (s *lifecycleLogSink) matching(module string) []lifecycleLogRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []lifecycleLogRecord
	for _, r := range s.records {
		if r.module == module {
			out = append(out, r)
		}
	}
	return out
}

func attachLifecycleLogSink(t *testing.T) *lifecycleLogSink {
	t.Helper()
	sink := &lifecycleLogSink{}
	detach := logger.AttachNativeSink(sink)
	require.NoError(t, logger.Init(logger.Logging{
		Env:   "prod",
		Level: "info",
		Native: logger.NativeLogging{
			Enabled: true,
			Level:   "info",
			TTLDays: 7,
		},
	}))
	t.Cleanup(func() {
		detach()
		_ = logger.Init(logger.Logging{Env: "prod", Level: "info"})
	})
	return sink
}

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
		sink := attachLifecycleLogSink(t)
		m := newCloudTransferMonitor(metrics, logger.GetLogger("lifecycle", "cloud-offload"))
		m.now = func() time.Time { return now }

		// 1 MB in 1s (< 2 MB/s): starts timer, does not warn immediately.
		lowWarn, _ := m.recordUpload("op-1", "b1", "g1", "seg-1", 1024*1024, time.Second, nil)
		require.False(t, lowWarn)

		// 29s later: still under 30s window.
		now = now.Add(29 * time.Second)
		lowWarn, _ = m.recordUpload("op-1", "b1", "g1", "seg-1", 1024*1024, time.Second, nil)
		require.False(t, lowWarn)

		// 30s elapsed: tripwire fires once.
		now = now.Add(time.Second)
		lowWarn, _ = m.recordUpload("op-1", "b1", "g1", "seg-1", 1024*1024, time.Second, nil)
		require.True(t, lowWarn)

		// Continued low speed does not re-emit Warn per file.
		now = now.Add(5 * time.Second)
		lowWarn, _ = m.recordUpload("op-1", "b1", "g1", "seg-1", 1024*1024, time.Second, nil)
		require.True(t, lowWarn)
		require.Len(t, sink.matching("LIFECYCLE.CLOUD-OFFLOAD"), 1)
		require.Equal(t, "op-1", sink.matching("LIFECYCLE.CLOUD-OFFLOAD")[0].fields["op_id"])

		// Speed recovers (4 MB/s): resets tripwire.
		now = now.Add(time.Second)
		lowWarn, _ = m.recordUpload("op-1", "b1", "g1", "seg-1", 4*1024*1024, time.Second, nil)
		require.False(t, lowWarn)
	})

	t.Run("throttle_ratio_exceeds_5_percent_on_503_and_429", func(t *testing.T) {
		sink := attachLifecycleLogSink(t)
		m := newCloudTransferMonitor(metrics, logger.GetLogger("lifecycle", "cloud-offload"))
		m.now = func() time.Time { return now }

		for range 19 {
			_, throttleWarn := m.recordUpload("op-2", "b1", "g1", "seg-1", 4*1024*1024, time.Second, nil)
			require.False(t, throttleWarn)
		}
		err503 := &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusServiceUnavailable}},
			Err:      &smithy.GenericAPIError{Code: "SlowDown"},
		}
		// 1/20 = 5.0% (not > 5%).
		_, throttleWarn := m.recordUpload("op-2", "b1", "g1", "seg-1", 0, time.Second, err503)
		require.False(t, throttleWarn)

		// 2/21 = 9.5% (> 5%) -> triggers warning once on state transition.
		err429 := &smithyhttp.ResponseError{
			Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusTooManyRequests}},
			Err:      &smithy.GenericAPIError{Code: "Throttling"},
		}
		_, throttleWarn = m.recordUpload("op-2", "b1", "g1", "seg-1", 0, time.Second, err429)
		require.True(t, throttleWarn)

		// Subsequent throttled file stays silent instead of spamming per request.
		_, throttleWarn = m.recordUpload("op-2", "b1", "g1", "seg-1", 0, time.Second, err429)
		require.True(t, throttleWarn)
		records := sink.matching("LIFECYCLE.CLOUD-OFFLOAD")
		require.Len(t, records, 1)
		require.Equal(t, zerolog.WarnLevel, records[0].level)
		require.Equal(t, "op-2", records[0].fields["op_id"])
	})

	t.Run("quota_cooldown_and_sla_breach_and_backlog_meters", func(t *testing.T) {
		m := newCloudTransferMonitor(metrics, logger.GetLogger("lifecycle", "cloud-offload"))
		m.now = func() time.Time { return now }
		m.quotaCooldown = time.Minute

		require.NoError(t, m.checkCooldown("b1", "g1"))
		m.recordUpload("op-3", "b1", "g1", "seg-1", 0, time.Second, remote.ErrQuotaExceeded)
		require.Equal(t, float64(1), quotaCounter.total)
		require.ErrorIs(t, m.checkCooldown("b1", "g1"), remote.ErrQuotaExceeded)

		// Different group unaffected.
		require.NoError(t, m.checkCooldown("b1", "g2"))

		// Cooldown expires after 1 minute.
		now = now.Add(time.Minute)
		require.NoError(t, m.checkCooldown("b1", "g1"))

		// SLA breach check.
		require.False(t, m.recordSegmentSLA("op-3", "g1", "seg-1", time.Hour, 24*time.Hour))
		require.Equal(t, float64(0), slaCounter.total)
		require.True(t, m.recordSegmentSLA("op-3", "g1", "seg-1", 25*time.Hour, 24*time.Hour))
		require.Equal(t, float64(1), slaCounter.total)

		// Backlog gauges.
		m.recordBacklog("g1", "/data", 2048, 90.5, 4096)
		require.Equal(t, float64(2048), pendingGauge.val)
		require.Equal(t, 90.5, oldestGauge.val)
		require.Equal(t, float64(4096), diskGauge.val)
	})
}
