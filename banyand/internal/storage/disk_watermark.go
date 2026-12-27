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

package storage

import (
	"sync"

	"github.com/shirou/gopsutil/v3/disk"
)

const (
	// DefaultCompactionPauseFreePercent pauses local LSM compaction below 20% free disk.
	DefaultCompactionPauseFreePercent = 20.0
	// DefaultIngestionRejectFreePercent rejects new ingestion writes below 5% free disk.
	DefaultIngestionRejectFreePercent = 5.0
)

// DiskWatermarkState describes the active disk backpressure tier for a volume path.
type DiskWatermarkState uint8

const (
	// DiskWatermarkNormal indicates free disk space is above all watermark thresholds.
	DiskWatermarkNormal DiskWatermarkState = iota
	// DiskWatermarkCompactionPaused indicates free disk space dropped below the compaction pause threshold.
	DiskWatermarkCompactionPaused
	// DiskWatermarkIngestionRejected indicates free disk space dropped below the emergency ingestion rejection threshold.
	DiskWatermarkIngestionRejected
)

// String returns the structured log label for s.
func (s DiskWatermarkState) String() string {
	switch s {
	case DiskWatermarkCompactionPaused:
		return "compaction_paused"
	case DiskWatermarkIngestionRejected:
		return "ingestion_rejected"
	default:
		return "normal"
	}
}

// DiskUsageStats holds total and free bytes for a local storage volume.
type DiskUsageStats struct {
	TotalBytes uint64
	FreeBytes  uint64
}

// DiskWatermarkObservation captures the current watermark tier and whether it transitioned since the last check.
type DiskWatermarkObservation struct {
	FreePercent float64
	FreeBytes   uint64
	Prev        DiskWatermarkState
	State       DiskWatermarkState
	Changed     bool
}

// DiskWatermarks evaluates two-tier local disk backpressure thresholds.
type DiskWatermarks struct {
	usageFn                    func(path string) (DiskUsageStats, error)
	states                     map[string]DiskWatermarkState
	CompactionPauseFreePercent float64
	IngestionRejectFreePercent float64
	mu                         sync.Mutex
}

// NewDiskWatermarks creates a DiskWatermarks checker with 20% compaction and 5% ingestion thresholds.
func NewDiskWatermarks() *DiskWatermarks {
	return &DiskWatermarks{
		usageFn:                    defaultDiskUsage,
		states:                     make(map[string]DiskWatermarkState),
		CompactionPauseFreePercent: DefaultCompactionPauseFreePercent,
		IngestionRejectFreePercent: DefaultIngestionRejectFreePercent,
	}
}

// WithUsageFunc overrides disk usage probing (used in tests and custom volume monitors).
func (w *DiskWatermarks) WithUsageFunc(fn func(path string) (DiskUsageStats, error)) *DiskWatermarks {
	w.usageFn = fn
	return w
}

// FreePercent returns the remaining free disk percentage and free bytes for path.
func (w *DiskWatermarks) FreePercent(path string) (freePct float64, freeBytes uint64, err error) {
	if w == nil || path == "" {
		return 100, 0, nil
	}
	fn := w.usageFn
	if fn == nil {
		fn = defaultDiskUsage
	}
	stats, err := fn(path)
	if err != nil {
		return 100, 0, err
	}
	if stats.TotalBytes == 0 {
		return 100, 0, nil
	}
	return (float64(stats.FreeBytes) / float64(stats.TotalBytes)) * 100, stats.FreeBytes, nil
}

// Observe evaluates path against configured watermarks and reports whether the state transitioned.
func (w *DiskWatermarks) Observe(path string) (DiskWatermarkObservation, error) {
	freePct, freeBytes, err := w.FreePercent(path)
	if err != nil {
		return DiskWatermarkObservation{FreePercent: freePct, FreeBytes: freeBytes}, err
	}
	state := w.classify(freePct)
	if w == nil || path == "" {
		return DiskWatermarkObservation{FreePercent: freePct, FreeBytes: freeBytes, State: state}, nil
	}

	w.mu.Lock()
	if w.states == nil {
		w.states = make(map[string]DiskWatermarkState)
	}
	prev := w.states[path]
	changed := prev != state
	w.states[path] = state
	w.mu.Unlock()

	return DiskWatermarkObservation{
		FreePercent: freePct,
		FreeBytes:   freeBytes,
		Prev:        prev,
		State:       state,
		Changed:     changed,
	}, nil
}

func (w *DiskWatermarks) classify(freePct float64) DiskWatermarkState {
	if w == nil {
		return DiskWatermarkNormal
	}
	if w.IngestionRejectFreePercent > 0 && freePct < w.IngestionRejectFreePercent {
		return DiskWatermarkIngestionRejected
	}
	if w.CompactionPauseFreePercent > 0 && freePct < w.CompactionPauseFreePercent {
		return DiskWatermarkCompactionPaused
	}
	return DiskWatermarkNormal
}

// PauseCompaction reports whether free disk on path dropped below the compaction pause threshold (20%).
func (w *DiskWatermarks) PauseCompaction(path string) bool {
	if w == nil || w.CompactionPauseFreePercent <= 0 {
		return false
	}
	freePct, _, err := w.FreePercent(path)
	if err != nil {
		return false
	}
	return freePct < w.CompactionPauseFreePercent
}

// RejectIngestion reports whether free disk on path dropped below the emergency ingestion threshold (5%).
func (w *DiskWatermarks) RejectIngestion(path string) bool {
	if w == nil || w.IngestionRejectFreePercent <= 0 {
		return false
	}
	freePct, _, err := w.FreePercent(path)
	if err != nil {
		return false
	}
	return freePct < w.IngestionRejectFreePercent
}

func defaultDiskUsage(path string) (DiskUsageStats, error) {
	usage, err := disk.Usage(path)
	if err != nil {
		return DiskUsageStats{}, err
	}
	return DiskUsageStats{
		TotalBytes: usage.Total,
		FreeBytes:  usage.Free,
	}, nil
}
