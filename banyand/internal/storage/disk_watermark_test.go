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
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiskWatermarks(t *testing.T) {
	t.Run("exact_20_and_5_percent_boundaries", func(t *testing.T) {
		const total = uint64(1000)
		cases := []struct {
			name            string
			free            uint64
			wantPause       bool
			wantRejectWrite bool
		}{
			{name: "healthy_50pct", free: 500, wantPause: false, wantRejectWrite: false},
			{name: "at_20pct_not_paused", free: 200, wantPause: false, wantRejectWrite: false},
			{name: "below_20pct_pauses_compaction", free: 199, wantPause: true, wantRejectWrite: false},
			{name: "at_5pct_pauses_only", free: 50, wantPause: true, wantRejectWrite: false},
			{name: "below_5pct_pauses_and_rejects", free: 49, wantPause: true, wantRejectWrite: true},
			{name: "zero_free", free: 0, wantPause: true, wantRejectWrite: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				w := NewDiskWatermarks().WithUsageFunc(func(string) (DiskUsageStats, error) {
					return DiskUsageStats{TotalBytes: total, FreeBytes: tc.free}, nil
				})
				require.Equal(t, tc.wantPause, w.PauseCompaction("/data"))
				require.Equal(t, tc.wantRejectWrite, w.RejectIngestion("/data"))
			})
		}
	})

	t.Run("fail_open_on_error_zero_total_and_nil_receiver", func(t *testing.T) {
		var nilWM *DiskWatermarks
		require.False(t, nilWM.PauseCompaction("/data"))
		require.False(t, nilWM.RejectIngestion("/data"))

		errWM := NewDiskWatermarks().WithUsageFunc(func(string) (DiskUsageStats, error) {
			return DiskUsageStats{}, errors.New("statfs failed")
		})
		require.False(t, errWM.PauseCompaction("/data"))
		require.False(t, errWM.RejectIngestion("/data"))

		zeroWM := NewDiskWatermarks().WithUsageFunc(func(string) (DiskUsageStats, error) {
			return DiskUsageStats{TotalBytes: 0, FreeBytes: 0}, nil
		})
		require.False(t, zeroWM.PauseCompaction("/data"))
		require.False(t, zeroWM.RejectIngestion("/data"))
	})

	t.Run("live_tempdir_usage_smoke", func(t *testing.T) {
		w := NewDiskWatermarks()
		pct, freeBytes, err := w.FreePercent(t.TempDir())
		require.NoError(t, err)
		require.GreaterOrEqual(t, pct, 0.0)
		require.LessOrEqual(t, pct, 100.0)
		require.Greater(t, freeBytes, uint64(0))
	})

	t.Run("observe_tracks_state_transitions_without_steady_state_noise", func(t *testing.T) {
		free := uint64(500)
		w := NewDiskWatermarks().WithUsageFunc(func(string) (DiskUsageStats, error) {
			return DiskUsageStats{TotalBytes: 1000, FreeBytes: free}, nil
		})

		obs, err := w.Observe("/data")
		require.NoError(t, err)
		require.Equal(t, DiskWatermarkNormal, obs.State)
		require.False(t, obs.Changed)

		// Drop below 20%: transition Normal -> CompactionPaused.
		free = 150
		obs, err = w.Observe("/data")
		require.NoError(t, err)
		require.True(t, obs.Changed)
		require.Equal(t, DiskWatermarkNormal, obs.Prev)
		require.Equal(t, DiskWatermarkCompactionPaused, obs.State)

		// Steady-state below 20%: no transition.
		obs, err = w.Observe("/data")
		require.NoError(t, err)
		require.False(t, obs.Changed)
		require.Equal(t, DiskWatermarkCompactionPaused, obs.State)

		// Drop below 5%: transition CompactionPaused -> IngestionRejected.
		free = 40
		obs, err = w.Observe("/data")
		require.NoError(t, err)
		require.True(t, obs.Changed)
		require.Equal(t, DiskWatermarkCompactionPaused, obs.Prev)
		require.Equal(t, DiskWatermarkIngestionRejected, obs.State)

		// Recover above 20%: transition IngestionRejected -> Normal.
		free = 400
		obs, err = w.Observe("/data")
		require.NoError(t, err)
		require.True(t, obs.Changed)
		require.Equal(t, DiskWatermarkIngestionRejected, obs.Prev)
		require.Equal(t, DiskWatermarkNormal, obs.State)
	})
}
