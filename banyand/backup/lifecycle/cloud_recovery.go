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
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	pkgfs "github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/logger"
)

const (
	resumeModeAuto         = "auto"
	resumeModeRestart      = "restart"
	resumeModeHaltAndAlert = "halt-and-alert"

	defaultResumeMode             = resumeModeAuto
	defaultOrphanMPUTTL           = 24 * time.Hour
	defaultMaxUploadLifetime      = 2 * time.Hour
	defaultOrphanMPUSafetyMargin  = time.Hour
	defaultOrphanMPUSweepInterval = 24 * time.Hour
	defaultCleanupContextTimeout  = 30 * time.Second
	maxCrashRecoveryRetries       = 3
	cloudCompactScratchPrefix     = "banyandb-cloud-compact-"
)

type cloudGroupOutcome uint8

const (
	cloudGroupSucceeded cloudGroupOutcome = iota
	cloudGroupFailed
	cloudGroupHalted
)

var errCloudGroupHalted = errors.New("cloud offload group halted due to interrupted session")

type shardRecoveryPlan struct {
	lockFile      pkgfs.File
	progress      *cloudOffloadProgress
	verifiedFiles map[string]cloudUploadedFile
}

func (p *shardRecoveryPlan) close() {
	if p != nil && p.lockFile != nil {
		_ = p.lockFile.Close()
		p.lockFile = nil
	}
}

type cloudSweepTarget struct {
	cs        *commonv1.CloudStorage
	groupName string
}

func validateResumeMode(mode string) error {
	switch mode {
	case resumeModeAuto, resumeModeRestart, resumeModeHaltAndAlert:
		return nil
	default:
		return fmt.Errorf("invalid lifecycle-resume-mode %q: must be one of %s, %s, %s",
			mode, resumeModeAuto, resumeModeRestart, resumeModeHaltAndAlert)
	}
}

func validateOrphanMPUBounds(orphanTTL, maxUploadLifetime time.Duration) error {
	if orphanTTL <= 0 {
		return fmt.Errorf("lifecycle-orphan-mpu-ttl must be positive, got %s", orphanTTL)
	}
	if maxUploadLifetime <= 0 {
		return fmt.Errorf("lifecycle-max-upload-lifetime must be positive, got %s", maxUploadLifetime)
	}
	minTTL := maxUploadLifetime + defaultOrphanMPUSafetyMargin
	if orphanTTL <= minTTL {
		return fmt.Errorf(
			"lifecycle-orphan-mpu-ttl (%s) must strictly exceed lifecycle-max-upload-lifetime (%s) + safety margin (%s) = %s",
			orphanTTL, maxUploadLifetime, defaultOrphanMPUSafetyMargin, minTTL,
		)
	}
	return nil
}

func newFreshCloudProgress(group *GroupConfig, target shardOffloadTarget, replicaPrefix string, itemCount int) *cloudOffloadProgress {
	return &cloudOffloadProgress{
		UpdatedAt:      time.Now().UTC(),
		CompletedFiles: make(map[string]cloudUploadedFile, itemCount),
		Catalog:        catalogDirName(group.Catalog),
		Group:          group.Metadata.Name,
		Segment:        "seg-" + target.segmentSuffix,
		NodeID:         group.SelfNodeID,
		ReplicaPrefix:  replicaPrefix,
		Status:         "UPLOADING",
		ShardID:        target.shardID,
	}
}

func (o *cloudOffloader) recoveryLogger() *logger.Logger {
	if o.recoveryL != nil {
		return o.recoveryL
	}
	return logger.GetLogger("lifecycle", "cloud-recovery")
}

func (o *cloudOffloader) effectiveResumeMode() string {
	if o.resumeMode == "" {
		return defaultResumeMode
	}
	return o.resumeMode
}

func (o *cloudOffloader) cleanupTimeout() time.Duration {
	if o.cleanupContextTimeout > 0 {
		return o.cleanupContextTimeout
	}
	return defaultCleanupContextTimeout
}

func (o *cloudOffloader) prepareShardRecovery(
	ctx context.Context,
	target shardOffloadTarget,
	replicaPrefix string,
	progressPath string,
	items []cloudUploadItem,
) (*shardRecoveryPlan, error) {
	recoveryStart := time.Now()
	group := target.group
	segmentName := "seg-" + target.segmentSuffix

	existing, loadErr := loadCloudOffloadProgress(progressPath)
	if loadErr != nil {
		if !errors.Is(loadErr, errCorruptCloudProgress) {
			return nil, loadErr
		}
		if o.effectiveResumeMode() == resumeModeHaltAndAlert {
			o.recoveryLogger().Warn().
				Str("op_id", target.opID).
				Str("group", group.Metadata.Name).
				Str("segment", segmentName).
				Str("mode", resumeModeHaltAndAlert).
				Int("aborted", 0).
				Int("failed", 0).
				Dur("duration", time.Since(recoveryStart)).
				Err(loadErr).
				Msg("corrupt cloud offload progress detected in halt-and-alert mode; halting group")
			haltedProgress := newFreshCloudProgress(group, target, replicaPrefix, len(items))
			return nil, o.haltInterruptedShard(target, progressPath, haltedProgress, recoveryStart)
		}
		o.recoveryLogger().Warn().
			Str("op_id", target.opID).
			Str("group", group.Metadata.Name).
			Str("segment", segmentName).
			Str("mode", resumeModeRestart).
			Int("aborted", 0).
			Int("failed", 0).
			Dur("duration", time.Since(recoveryStart)).
			Err(loadErr).
			Msg("corrupt cloud offload progress detected; falling back to restart mode")
		return o.executeRestartRecovery(ctx, target, replicaPrefix, progressPath, len(items), 0, recoveryStart)
	}
	if existing == nil {
		return &shardRecoveryPlan{
			progress: newFreshCloudProgress(group, target, replicaPrefix, len(items)),
		}, nil
	}

	if existing.Halted {
		return nil, o.haltInterruptedShard(target, progressPath, existing, recoveryStart)
	}

	existing.RetryCount++
	existing.Catalog = catalogDirName(group.Catalog)
	existing.ReplicaPrefix = replicaPrefix
	existing.UpdatedAt = time.Now().UTC()
	if saveErr := saveCloudOffloadProgress(progressPath, existing); saveErr != nil {
		return nil, saveErr
	}

	effectiveMode := o.effectiveResumeMode()
	if existing.RetryCount > maxCrashRecoveryRetries {
		effectiveMode = resumeModeHaltAndAlert
	}

	switch effectiveMode {
	case resumeModeHaltAndAlert:
		return nil, o.haltInterruptedShard(target, progressPath, existing, recoveryStart)
	case resumeModeRestart:
		return o.executeRestartRecovery(ctx, target, replicaPrefix, progressPath, len(items), existing.RetryCount, recoveryStart)
	default:
		return o.executeAutoRecovery(ctx, target, replicaPrefix, existing, items, recoveryStart)
	}
}

func (o *cloudOffloader) haltInterruptedShard(
	target shardOffloadTarget,
	progressPath string,
	progress *cloudOffloadProgress,
	recoveryStart time.Time,
) error {
	groupName := target.group.Metadata.Name
	segmentName := "seg-" + target.segmentSuffix

	progress.Halted = true
	progress.Status = "HALTED"
	progress.UpdatedAt = time.Now().UTC()
	if saveErr := saveCloudOffloadProgress(progressPath, progress); saveErr != nil {
		return saveErr
	}

	o.monitor.recordInterruptedSession(groupName, segmentName, resumeModeHaltAndAlert)
	o.recoveryLogger().Error().
		Str("op_id", target.opID).
		Str("group", groupName).
		Str("segment", segmentName).
		Str("mode", resumeModeHaltAndAlert).
		Int("aborted", 0).
		Int("failed", 0).
		Int("retry_count", progress.RetryCount).
		Dur("duration", time.Since(recoveryStart)).
		Err(errCloudGroupHalted).
		Msg("cloud offload halted due to interrupted session; operator resume required")
	return fmt.Errorf("%w: group=%s segment=%s shard=%d", errCloudGroupHalted, groupName, segmentName, target.shardID)
}

func (o *cloudOffloader) executeAutoRecovery(
	ctx context.Context,
	target shardOffloadTarget,
	replicaPrefix string,
	existing *cloudOffloadProgress,
	items []cloudUploadItem,
	recoveryStart time.Time,
) (*shardRecoveryPlan, error) {
	groupName := target.group.Metadata.Name
	segmentName := "seg-" + target.segmentSuffix
	o.monitor.recordInterruptedSession(groupName, segmentName, resumeModeAuto)

	verifiedFiles := make(map[string]cloudUploadedFile, len(existing.CompletedFiles))
	for _, item := range items {
		entry, ok := existing.CompletedFiles[item.RelPath]
		if !ok {
			continue
		}
		expectedKey := replicaPrefix + item.RelPath
		if entry.RemoteKey == "" {
			entry.RemoteKey = expectedKey
		}
		if entry.RemoteKey != expectedKey {
			delete(existing.CompletedFiles, item.RelPath)
			continue
		}
		verified, ok := o.verifyResumedFile(ctx, item.LocalPath, entry)
		if !ok {
			delete(existing.CompletedFiles, item.RelPath)
			continue
		}
		verifiedFiles[item.RelPath] = verified
	}

	existing.Status = "UPLOADING"
	existing.UpdatedAt = time.Now().UTC()

	o.recoveryLogger().Info().
		Str("op_id", target.opID).
		Str("group", groupName).
		Str("segment", segmentName).
		Str("mode", resumeModeAuto).
		Int("aborted", 0).
		Int("failed", 0).
		Int("resumed_files", len(verifiedFiles)).
		Dur("duration", time.Since(recoveryStart)).
		Msg("cloud offload auto recovery audit completed")

	return &shardRecoveryPlan{
		progress:      existing,
		verifiedFiles: verifiedFiles,
	}, nil
}

func (o *cloudOffloader) verifyResumedFile(ctx context.Context, localPath string, entry cloudUploadedFile) (cloudUploadedFile, bool) {
	localSize, localCRC, err := computeFileCRC32C(localPath)
	if err != nil {
		return cloudUploadedFile{}, false
	}
	if localSize != entry.Size || localCRC != entry.ChecksumCRC32C {
		return cloudUploadedFile{}, false
	}
	info, statErr := o.statFS.Stat(ctx, entry.RemoteKey)
	if statErr != nil {
		return cloudUploadedFile{}, false
	}
	if info.Size != localSize || info.ChecksumCRC32C != localCRC {
		return cloudUploadedFile{}, false
	}
	return cloudUploadedFile{
		RemoteKey:      entry.RemoteKey,
		ETag:           info.ETag,
		ChecksumCRC32C: info.ChecksumCRC32C,
		Size:           info.Size,
	}, true
}

func (o *cloudOffloader) executeRestartRecovery(
	ctx context.Context,
	target shardOffloadTarget,
	replicaPrefix string,
	progressPath string,
	itemCount int,
	retryCount int,
	recoveryStart time.Time,
) (*shardRecoveryPlan, error) {
	group := target.group
	groupName := group.Metadata.Name
	segmentName := "seg-" + target.segmentSuffix
	targetName := group.CloudStorage.GetTarget()

	o.monitor.recordInterruptedSession(groupName, segmentName, resumeModeRestart)

	lockPath := o.replicaLockPath(groupName, target.segmentSuffix, target.shardID)
	lockFile, lockErr := acquireReplicaLock(lockPath)
	if lockErr != nil {
		return nil, lockErr
	}

	cleanupStats, cleanupErr := o.abortReplicaIncompleteUploads(ctx, replicaPrefix)
	if cleanupErr != nil {
		_ = lockFile.Close()
		o.monitor.recordOrphanMPUCleanupError(targetName, groupName, cleanupErrorReason(cleanupErr))
		o.recoveryLogger().Error().
			Str("op_id", target.opID).
			Str("group", groupName).
			Str("segment", segmentName).
			Str("mode", resumeModeRestart).
			Int("aborted", cleanupStats.Aborted).
			Int("failed", cleanupStats.Failed).
			Dur("duration", time.Since(recoveryStart)).
			Err(cleanupErr).
			Msg("cloud offload restart recovery failed to abort incomplete multipart uploads")
		return nil, fmt.Errorf("abort incomplete multipart uploads under %q: %w", replicaPrefix, cleanupErr)
	}
	if cleanupStats.Aborted > 0 {
		o.monitor.recordOrphanMPUAborted(targetName, groupName, cleanupStats.Aborted)
	}

	if delErr := o.deleteStagedReplicaObjects(ctx, replicaPrefix); delErr != nil {
		_ = lockFile.Close()
		o.recoveryLogger().Error().
			Str("op_id", target.opID).
			Str("group", groupName).
			Str("segment", segmentName).
			Str("mode", resumeModeRestart).
			Int("aborted", cleanupStats.Aborted).
			Int("failed", cleanupStats.Failed).
			Dur("duration", time.Since(recoveryStart)).
			Err(delErr).
			Msg("cloud offload restart recovery failed to purge staged remote files")
		return nil, delErr
	}

	if delErr := deleteCloudOffloadProgress(progressPath); delErr != nil {
		_ = lockFile.Close()
		return nil, delErr
	}

	o.recoveryLogger().Info().
		Str("op_id", target.opID).
		Str("group", groupName).
		Str("segment", segmentName).
		Str("mode", resumeModeRestart).
		Int("aborted", cleanupStats.Aborted).
		Int("failed", cleanupStats.Failed).
		Dur("duration", time.Since(recoveryStart)).
		Msg("cloud offload restart recovery completed")

	fresh := newFreshCloudProgress(group, target, replicaPrefix, itemCount)
	fresh.RetryCount = retryCount
	return &shardRecoveryPlan{
		lockFile: lockFile,
		progress: fresh,
	}, nil
}

func (o *cloudOffloader) abortReplicaIncompleteUploads(ctx context.Context, replicaPrefix string) (remote.IncompleteUploadCleanupStats, error) {
	cleaner, ok := o.fs.(remote.IncompleteUploadCleaner)
	if !ok {
		return remote.IncompleteUploadCleanupStats{}, nil
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), o.cleanupTimeout())
	defer cancel()

	if statsCleaner, hasStats := o.fs.(remote.IncompleteUploadStatsCleaner); hasStats {
		return statsCleaner.AbortIncompleteUploadsWithStats(cleanupCtx, replicaPrefix, 0)
	}
	return remote.IncompleteUploadCleanupStats{}, cleaner.AbortIncompleteUploads(cleanupCtx, replicaPrefix, 0)
}

func (o *cloudOffloader) deleteStagedReplicaObjects(ctx context.Context, replicaPrefix string) error {
	keys, err := o.fs.List(ctx, replicaPrefix)
	if err != nil {
		return fmt.Errorf("list staged cloud objects under %q: %w", replicaPrefix, err)
	}
	manifestsPrefix := replicaPrefix + "manifests/"
	for _, key := range keys {
		if strings.HasPrefix(key, manifestsPrefix) ||
			strings.HasPrefix(strings.TrimPrefix(key, replicaPrefix), "manifests/") ||
			strings.Contains(key, "/manifests/") ||
			strings.HasSuffix(key, ".snp") {
			continue
		}
		if delErr := o.fs.Delete(ctx, key); delErr != nil {
			return fmt.Errorf("delete staged cloud object %q: %w", key, delErr)
		}
	}
	return nil
}

func cleanStaleCloudCompactScratchDirs(scratchDir string, rl *logger.Logger) int {
	if scratchDir == "" {
		return 0
	}
	entries, err := os.ReadDir(scratchDir)
	if err != nil {
		return 0
	}
	var removed int
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), cloudCompactScratchPrefix) {
			continue
		}
		target := filepath.Join(scratchDir, entry.Name())
		if rmErr := os.RemoveAll(target); rmErr != nil {
			if rl != nil {
				rl.Warn().Str("path", target).Err(rmErr).Msg("failed to remove stale cloud compact scratch dir")
			}
			continue
		}
		removed++
	}
	if removed > 0 && rl != nil {
		rl.Info().
			Str("scratch_dir", scratchDir).
			Int("removed", removed).
			Msg("cleaned stale cloud compact scratch directories")
	}
	return removed
}

func cleanupErrorReason(err error) string {
	if errors.Is(err, remote.ErrCleanupPermissionDenied) {
		return "permission_denied"
	}
	return "cleanup_failed"
}

func (l *lifecycleService) recoveryLogger() *logger.Logger {
	if l.recoveryL != nil {
		return l.recoveryL
	}
	if l.l != nil {
		return l.l.Named("cloud-recovery")
	}
	return logger.GetLogger("lifecycle", "cloud-recovery")
}

func collectCloudSweepTargets(groups []*commonv1.Group) []cloudSweepTarget {
	seen := make(map[string]struct{})
	var targets []cloudSweepTarget
	for _, g := range groups {
		if g == nil || g.ResourceOpts == nil {
			continue
		}
		groupName := g.GetMetadata().GetName()
		for _, st := range g.ResourceOpts.Stages {
			cs := st.GetCloudStorage()
			if cs == nil {
				continue
			}
			key := strings.ToLower(cs.GetProvider()) + "\x00" + strings.Trim(cs.GetTarget(), "/") + "\x00" + strings.Trim(cs.GetPrefix(), "/")
			if _, exists := seen[key]; exists {
				continue
			}
			seen[key] = struct{}{}
			targets = append(targets, cloudSweepTarget{cs: cs, groupName: groupName})
		}
	}
	return targets
}

func (l *lifecycleService) maybeRunOrphanMPUSweep(ctx context.Context, groups []*commonv1.Group) {
	if len(collectCloudSweepTargets(groups)) == 0 {
		return
	}
	l.lastOrphanSweepMu.Lock()
	now := time.Now()
	if !l.lastOrphanSweepAt.IsZero() && now.Sub(l.lastOrphanSweepAt) < defaultOrphanMPUSweepInterval {
		l.lastOrphanSweepMu.Unlock()
		return
	}
	l.lastOrphanSweepAt = now
	l.lastOrphanSweepMu.Unlock()

	if err := l.runOrphanMPUSweep(ctx, groups); err != nil {
		l.recoveryLogger().Error().
			Str("mode", "scheduled-sweep").
			Err(err).
			Msg("scheduled orphan multipart upload sweep skipped due to unsafe configuration")
	}
}

func (l *lifecycleService) runScheduledOrphanSweepTick(ctx context.Context) {
	if l.metadata == nil {
		return
	}
	groups, err := l.metadata.GroupRegistry().ListGroup(ctx)
	if err != nil {
		l.recoveryLogger().Warn().
			Str("mode", "scheduled-sweep").
			Err(err).
			Msg("failed to list groups for scheduled orphan multipart upload sweep")
		return
	}
	l.maybeRunOrphanMPUSweep(ctx, groups)
}

func (l *lifecycleService) runOrphanMPUSweep(ctx context.Context, groups []*commonv1.Group) error {
	if err := validateOrphanMPUBounds(l.orphanMPUTTL, l.maxUploadLifetime); err != nil {
		return err
	}
	targets := collectCloudSweepTargets(groups)
	if len(targets) == 0 {
		return nil
	}

	rl := l.recoveryLogger()
	for _, target := range targets {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		l.sweepCloudTarget(ctx, rl, target)
	}
	return nil
}

func (l *lifecycleService) sweepCloudTarget(ctx context.Context, rl *logger.Logger, target cloudSweepTarget) {
	opID := uuid.NewString()
	start := time.Now()
	targetName := target.cs.GetTarget()

	cloudFS, err := l.openCloudFS(ctx, target.cs)
	if err != nil {
		l.cloudMonitor.recordOrphanMPUCleanupError(targetName, target.groupName, "open_failed")
		rl.Error().
			Str("op_id", opID).
			Str("group", target.groupName).
			Str("segment", "").
			Str("mode", "scheduled-sweep").
			Str("target", targetName).
			Int("aborted", 0).
			Int("failed", 1).
			Dur("duration", time.Since(start)).
			Err(err).
			Msg("failed to open cloud storage filesystem for orphan multipart upload sweep")
		return
	}
	defer func() { _ = cloudFS.Close() }()

	cleaner, ok := cloudFS.(remote.IncompleteUploadCleaner)
	if !ok {
		return
	}

	sweepCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultCleanupContextTimeout)
	var stats remote.IncompleteUploadCleanupStats
	var sweepErr error
	if statsCleaner, hasStats := cloudFS.(remote.IncompleteUploadStatsCleaner); hasStats {
		stats, sweepErr = statsCleaner.AbortIncompleteUploadsWithStats(sweepCtx, "", l.orphanMPUTTL)
	} else {
		sweepErr = cleaner.AbortIncompleteUploads(sweepCtx, "", l.orphanMPUTTL)
	}
	cancel()

	if errors.Is(sweepErr, remote.ErrCleanupPermissionDenied) {
		l.cloudMonitor.recordOrphanMPUCleanupError(targetName, target.groupName, "permission_denied")
		rl.Warn().
			Str("op_id", opID).
			Str("group", target.groupName).
			Str("segment", "").
			Str("mode", "scheduled-sweep").
			Str("target", targetName).
			Int("aborted", stats.Aborted).
			Int("failed", stats.Failed).
			Dur("duration", time.Since(start)).
			Err(sweepErr).
			Msg("orphan multipart upload sweep skipped due to missing IAM permissions (requires s3:ListBucketMultipartUploads, s3:AbortMultipartUpload, s3:ListMultipartUploadParts)")
		return
	}
	if sweepErr != nil {
		l.cloudMonitor.recordOrphanMPUCleanupError(targetName, target.groupName, "cleanup_failed")
		rl.Error().
			Str("op_id", opID).
			Str("group", target.groupName).
			Str("segment", "").
			Str("mode", "scheduled-sweep").
			Str("target", targetName).
			Int("aborted", stats.Aborted).
			Int("failed", stats.Failed).
			Dur("duration", time.Since(start)).
			Err(sweepErr).
			Msg("orphan multipart upload sweep failed")
		return
	}
	if stats.Aborted > 0 {
		l.cloudMonitor.recordOrphanMPUAborted(targetName, target.groupName, stats.Aborted)
	}
	rl.Info().
		Str("op_id", opID).
		Str("group", target.groupName).
		Str("segment", "").
		Str("mode", "scheduled-sweep").
		Str("target", targetName).
		Int("aborted", stats.Aborted).
		Int("failed", stats.Failed).
		Dur("duration", time.Since(start)).
		Msg("orphan multipart upload sweep completed")
}
