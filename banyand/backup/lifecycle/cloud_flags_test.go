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
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

func TestCloudOffloadFlagsWithCobra(t *testing.T) {
	cmd := NewCommand()

	indexPath := filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile)
	scratchDir := t.TempDir()

	require.NoError(t, cmd.ParseFlags([]string{
		"--cloud-groups-index-path=" + indexPath,
		"--lifecycle-pre-upload-compact=false",
		"--lifecycle-scratch-dir=" + scratchDir,
		"--lifecycle-prune-local-replicas=false",
		"--s3-endpoint=http://127.0.0.1:9000",
		"--s3-use-path-style=true",
		"--lifecycle-resume-mode=restart",
		"--lifecycle-orphan-mpu-ttl=48h",
		"--lifecycle-max-upload-lifetime=4h",
	}))

	gotIndex, err := cmd.Flags().GetString("cloud-groups-index-path")
	require.NoError(t, err)
	require.Equal(t, indexPath, gotIndex)

	gotCompact, err := cmd.Flags().GetBool("lifecycle-pre-upload-compact")
	require.NoError(t, err)
	require.False(t, gotCompact)

	gotScratch, err := cmd.Flags().GetString("lifecycle-scratch-dir")
	require.NoError(t, err)
	require.Equal(t, scratchDir, gotScratch)

	gotPrune, err := cmd.Flags().GetBool("lifecycle-prune-local-replicas")
	require.NoError(t, err)
	require.False(t, gotPrune)

	gotEndpoint, err := cmd.Flags().GetString("s3-endpoint")
	require.NoError(t, err)
	require.Equal(t, "http://127.0.0.1:9000", gotEndpoint)

	gotPathStyle, err := cmd.Flags().GetBool("s3-use-path-style")
	require.NoError(t, err)
	require.True(t, gotPathStyle)

	gotResumeMode, err := cmd.Flags().GetString("lifecycle-resume-mode")
	require.NoError(t, err)
	require.Equal(t, "restart", gotResumeMode)

	gotOrphanTTL, err := cmd.Flags().GetDuration("lifecycle-orphan-mpu-ttl")
	require.NoError(t, err)
	require.Equal(t, 48*time.Hour, gotOrphanTTL)

	gotMaxUpload, err := cmd.Flags().GetDuration("lifecycle-max-upload-lifetime")
	require.NoError(t, err)
	require.Equal(t, 4*time.Hour, gotMaxUpload)
}

func TestCloudOffloadFlagValidation(t *testing.T) {
	newSvc := func(args ...string) *lifecycleService {
		svc := &lifecycleService{orphanPolicyStr: "archive", orphanArchiveSubdir: "archive"}
		fs := svc.FlagSet()
		require.NoError(t, fs.Parse(args))
		return svc
	}

	t.Run("defaults_valid", func(t *testing.T) {
		svc := newSvc()
		require.True(t, svc.preUploadCompact)
		require.True(t, svc.pruneLocalReplicas)
		require.Equal(t, resumeModeAuto, svc.resumeMode)
		require.Equal(t, 24*time.Hour, svc.orphanMPUTTL)
		require.Equal(t, 2*time.Hour, svc.maxUploadLifetime)
		require.NoError(t, svc.Validate())
	})

	t.Run("accepts_valid_resume_modes_and_safe_ttl_bounds", func(t *testing.T) {
		for _, mode := range []string{"auto", "restart", "halt-and-alert"} {
			svc := newSvc(
				"--lifecycle-resume-mode="+mode,
				"--lifecycle-max-upload-lifetime=2h",
				"--lifecycle-orphan-mpu-ttl=3h1m",
			)
			require.NoError(t, svc.Validate(), "mode=%s", mode)
		}
	})

	t.Run("rejects_unknown_resume_mode", func(t *testing.T) {
		svc := newSvc("--lifecycle-resume-mode=bogus")
		require.ErrorContains(t, svc.Validate(), "invalid lifecycle-resume-mode")
	})

	t.Run("rejects_non_positive_ttl_and_upload_lifetime", func(t *testing.T) {
		svc := newSvc("--lifecycle-orphan-mpu-ttl=0s")
		require.ErrorContains(t, svc.Validate(), "lifecycle-orphan-mpu-ttl must be positive")

		svc = newSvc("--lifecycle-orphan-mpu-ttl=-1h")
		require.ErrorContains(t, svc.Validate(), "lifecycle-orphan-mpu-ttl must be positive")

		svc = newSvc("--lifecycle-max-upload-lifetime=0s")
		require.ErrorContains(t, svc.Validate(), "lifecycle-max-upload-lifetime must be positive")

		svc = newSvc("--lifecycle-max-upload-lifetime=-5m")
		require.ErrorContains(t, svc.Validate(), "lifecycle-max-upload-lifetime must be positive")
	})

	t.Run("rejects_unsafe_orphan_mpu_ttl_within_lifetime_plus_safety_margin", func(t *testing.T) {
		// Equal to maxUploadLifetime (2h) + safetyMargin (1h) = 3h must fail (must strictly exceed).
		svc := newSvc("--lifecycle-max-upload-lifetime=2h", "--lifecycle-orphan-mpu-ttl=3h")
		require.ErrorContains(t, svc.Validate(), "must strictly exceed")

		// Strictly less than maxUploadLifetime + safetyMargin must fail.
		svc = newSvc("--lifecycle-max-upload-lifetime=2h", "--lifecycle-orphan-mpu-ttl=2h30m")
		require.ErrorContains(t, svc.Validate(), "must strictly exceed")
	})

	t.Run("rejects_directory_as_index_path", func(t *testing.T) {
		svc := newSvc("--cloud-groups-index-path=" + t.TempDir())
		require.ErrorContains(t, svc.Validate(), "cloud-groups-index-path must be a file path")
	})

	t.Run("rejects_file_as_scratch_dir", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "not-a-dir")
		require.NoError(t, os.WriteFile(filePath, []byte("x"), 0o600))
		svc := newSvc("--lifecycle-scratch-dir=" + filePath)
		require.ErrorContains(t, svc.Validate(), "lifecycle-scratch-dir must be a directory")
	})
}

func TestLoadCloudGroupsIndex(t *testing.T) {
	svc := &lifecycleService{l: logger.GetLogger("test")}
	require.Nil(t, svc.loadCloudGroupsIndex(context.Background()))

	indexPath := filepath.Join(t.TempDir(), cloud.DefaultCloudGroupsIndexFile)
	g := &commonv1.Group{
		Metadata: &commonv1.Metadata{Name: "sw_metric"},
		Catalog:  commonv1.Catalog_CATALOG_MEASURE,
		ResourceOpts: &commonv1.ResourceOpts{
			Stages: []*commonv1.LifecycleStage{
				{Name: "cold", Close: true, CloudStorage: &commonv1.CloudStorage{Provider: "s3", Target: "bucket-1"}},
			},
		},
	}
	require.NoError(t, cloud.WriteIndex(indexPath, cloud.BuildIndex([]*commonv1.Group{g}, time.Unix(100, 0))))

	svc.cloudGroupsIndexPath = indexPath
	idx := svc.loadCloudGroupsIndex(context.Background())
	require.NotNil(t, idx)
	require.Len(t, idx.Groups, 1)
	require.Equal(t, "sw_metric", idx.Groups[0].Name)
}
