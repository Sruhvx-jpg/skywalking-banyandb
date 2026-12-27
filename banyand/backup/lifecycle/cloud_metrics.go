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
	"errors"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/meter"
)

const (
	cloudLowSpeedBytesPerSec  = 2 * 1024 * 1024 // 2 MB/s tripwire
	cloudLowSpeedWindow       = 30 * time.Second
	cloudThrottleWindow       = time.Minute
	cloudThrottleRatioLimit   = 0.05 // > 5% throttled (503/429)
	cloudDefaultQuotaCooldown = 5 * time.Minute
)

type cloudOffloadMetrics struct {
	pendingUploadBytes          meter.Gauge
	oldestPendingSegmentSeconds meter.Gauge
	localDiskFreeBytes          meter.Gauge
	uploadSLABreachTotal        meter.Counter
	remoteQuotaExceededTotal    meter.Counter
	interruptedSessionTotal     meter.Counter
	orphanMPUAbortedTotal       meter.Counter
	orphanMPUCleanupErrorsTotal meter.Counter
}

func newCloudOffloadMetrics(omr observability.MetricsRegistry) *cloudOffloadMetrics {
	if omr == nil {
		return nil
	}
	factory := omr.With(observability.RootScope)
	return &cloudOffloadMetrics{
		pendingUploadBytes:          factory.NewGauge("lifecycle_pending_upload_bytes", "group"),
		oldestPendingSegmentSeconds: factory.NewGauge("lifecycle_oldest_pending_segment_seconds", "group"),
		localDiskFreeBytes:          factory.NewGauge("storage_local_disk_free_bytes", "path"),
		uploadSLABreachTotal:        factory.NewCounter("lifecycle_upload_sla_breach_total", "group"),
		remoteQuotaExceededTotal:    factory.NewCounter("lifecycle_remote_quota_exceeded_total", "target", "group"),
		interruptedSessionTotal:     factory.NewCounter("lifecycle_interrupted_session_total", "group", "segment", "mode"),
		orphanMPUAbortedTotal:       factory.NewCounter("lifecycle_orphan_mpu_aborted_total", "target", "group"),
		orphanMPUCleanupErrorsTotal: factory.NewCounter("lifecycle_orphan_mpu_cleanup_errors_total", "target", "group", "reason"),
	}
}

type transferSample struct {
	at        time.Time
	throttled bool
}

type cloudTransferMonitor struct {
	metrics            *cloudOffloadMetrics
	l                  *logger.Logger
	now                func() time.Time
	quotaCooldownUntil map[string]time.Time
	samples            []transferSample
	lowSpeedSince      time.Time
	quotaCooldown      time.Duration
	mu                 sync.Mutex
	throttleActive     bool
	lowSpeedActive     bool
}

func newCloudTransferMonitor(metrics *cloudOffloadMetrics, l *logger.Logger) *cloudTransferMonitor {
	return &cloudTransferMonitor{
		metrics:            metrics,
		l:                  l,
		now:                time.Now,
		quotaCooldownUntil: make(map[string]time.Time),
		quotaCooldown:      cloudDefaultQuotaCooldown,
	}
}

func (m *cloudTransferMonitor) checkCooldown(target, group string) error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	until, ok := m.quotaCooldownUntil[target+"|"+group]
	if !ok {
		return nil
	}
	now := m.now()
	if now.Before(until) {
		return fmt.Errorf("%w: target %q group %q in cooldown until %s", remote.ErrQuotaExceeded, target, group, until.Format(time.RFC3339))
	}
	delete(m.quotaCooldownUntil, target+"|"+group)
	return nil
}

func (m *cloudTransferMonitor) recordUpload(opID, target, group, segment string, uploadedBytes int64, dur time.Duration, err error) (lowSpeedWarn, throttleWarn bool) {
	if m == nil {
		return false, false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()

	if errors.Is(err, remote.ErrQuotaExceeded) {
		m.quotaCooldownUntil[target+"|"+group] = now.Add(m.quotaCooldown)
		if m.metrics != nil && m.metrics.remoteQuotaExceededTotal != nil {
			m.metrics.remoteQuotaExceededTotal.Inc(1, target, group)
		}
		if m.l != nil {
			m.l.Error().
				Str("op_id", opID).
				Str("target", target).
				Str("group", group).
				Str("segment", segment).
				Dur("cooldown", m.quotaCooldown).
				Err(err).
				Msg("cloud storage quota exceeded; tripping cooldown circuit breaker")
		}
		return false, false
	}

	throttled := isThrottledError(err)
	m.samples = append(m.samples, transferSample{at: now, throttled: throttled})
	cutoff := now.Add(-cloudThrottleWindow)
	keep := m.samples[:0]
	var throttledCount int
	for _, s := range m.samples {
		if s.at.Before(cutoff) {
			continue
		}
		keep = append(keep, s)
		if s.throttled {
			throttledCount++
		}
	}
	m.samples = keep

	if len(m.samples) > 0 && float64(throttledCount)/float64(len(m.samples)) > cloudThrottleRatioLimit {
		throttleWarn = true
		if !m.throttleActive {
			m.throttleActive = true
			if m.l != nil {
				m.l.Warn().
					Str("op_id", opID).
					Str("target", target).
					Str("group", group).
					Str("segment", segment).
					Int("throttled", throttledCount).
					Int("total", len(m.samples)).
					Msg("cloud upload throttling ratio exceeded 5% over 1m window")
			}
		}
	} else {
		m.throttleActive = false
	}

	if err == nil && dur > 0 {
		bps := float64(uploadedBytes) / dur.Seconds()
		if bps < cloudLowSpeedBytesPerSec {
			if m.lowSpeedSince.IsZero() {
				m.lowSpeedSince = now
			}
			if now.Sub(m.lowSpeedSince) >= cloudLowSpeedWindow {
				lowSpeedWarn = true
				if !m.lowSpeedActive {
					m.lowSpeedActive = true
					if m.l != nil {
						m.l.Warn().
							Str("op_id", opID).
							Str("target", target).
							Str("group", group).
							Str("segment", segment).
							Float64("bytes_per_sec", bps).
							Msg("cloud upload throughput stayed below 2 MB/s for 30s")
					}
				}
			}
		} else {
			m.lowSpeedSince = time.Time{}
			m.lowSpeedActive = false
		}
	}
	return lowSpeedWarn, throttleWarn
}

func (m *cloudTransferMonitor) recordSegmentSLA(opID, group, segment string, uploadDur, segInterval time.Duration) bool {
	if m == nil || segInterval <= 0 || uploadDur <= segInterval {
		return false
	}
	if m.metrics != nil && m.metrics.uploadSLABreachTotal != nil {
		m.metrics.uploadSLABreachTotal.Inc(1, group)
	}
	if m.l != nil {
		m.l.Error().
			Str("op_id", opID).
			Str("group", group).
			Str("segment", segment).
			Dur("duration", uploadDur).
			Dur("segment_interval", segInterval).
			Msg("cloud upload duration breached segment interval SLA")
	}
	return true
}

func (m *cloudTransferMonitor) recordBacklog(group, diskPath string, pendingBytes int64, oldestPendingSec float64, freeDiskBytes uint64) {
	if m == nil || m.metrics == nil {
		return
	}
	if m.metrics.pendingUploadBytes != nil {
		m.metrics.pendingUploadBytes.Set(float64(pendingBytes), group)
	}
	if m.metrics.oldestPendingSegmentSeconds != nil {
		m.metrics.oldestPendingSegmentSeconds.Set(oldestPendingSec, group)
	}
	if m.metrics.localDiskFreeBytes != nil && diskPath != "" {
		m.metrics.localDiskFreeBytes.Set(float64(freeDiskBytes), diskPath)
	}
}

func (m *cloudTransferMonitor) recordInterruptedSession(group, segment, mode string) {
	if m == nil || m.metrics == nil || m.metrics.interruptedSessionTotal == nil {
		return
	}
	m.metrics.interruptedSessionTotal.Inc(1, group, segment, mode)
}

func (m *cloudTransferMonitor) recordOrphanMPUAborted(target, group string, count int) {
	if m == nil || m.metrics == nil || m.metrics.orphanMPUAbortedTotal == nil || count <= 0 {
		return
	}
	m.metrics.orphanMPUAbortedTotal.Inc(float64(count), target, group)
}

func (m *cloudTransferMonitor) recordOrphanMPUCleanupError(target, group, reason string) {
	if m == nil || m.metrics == nil || m.metrics.orphanMPUCleanupErrorsTotal == nil {
		return
	}
	m.metrics.orphanMPUCleanupErrorsTotal.Inc(1, target, group, reason)
}

func isThrottledError(err error) bool {
	if err == nil {
		return false
	}
	var respErr *smithyhttp.ResponseError
	if errors.As(err, &respErr) {
		code := respErr.HTTPStatusCode()
		if code == http.StatusServiceUnavailable || code == http.StatusTooManyRequests {
			return true
		}
	}
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}
	switch apiErr.ErrorCode() {
	case "SlowDown", "Throttling", "ThrottlingException", "RequestLimitExceeded":
		return true
	default:
		return false
	}
}
