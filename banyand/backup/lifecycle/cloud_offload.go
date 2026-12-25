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
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/apache/skywalking-banyandb/api/common"
	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	"github.com/apache/skywalking-banyandb/banyand/internal/storage"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	remoteaws "github.com/apache/skywalking-banyandb/pkg/fs/remote/aws"
	remoteconfig "github.com/apache/skywalking-banyandb/pkg/fs/remote/config"
	"github.com/apache/skywalking-banyandb/pkg/timestamp"
)

type cloudOffloadConfig struct {
	Monitor            *cloudTransferMonitor
	ScratchDir         string
	ProgressDir        string
	PreUploadCompact   bool
	PruneLocalReplicas bool
}

type cloudOffloader struct {
	fs                 remote.FS
	statFS             remote.StatFS
	monitor            *cloudTransferMonitor
	scratchDir         string
	progressDir        string
	preUploadCompact   bool
	pruneLocalReplicas bool
}

type shardOffloadTarget struct {
	group         *GroupConfig
	segmentSuffix string
	segmentDir    string
	shardDir      string
	snapshotID    string
	shardID       uint32
}

type cloudUploadItem struct {
	LocalPath string
	RelPath   string
}

type segmentShardDir struct {
	dir string
	id  uint32
}

func newCloudOffloader(cloudFS remote.FS, cfg cloudOffloadConfig) (*cloudOffloader, error) {
	if cloudFS == nil {
		return nil, fmt.Errorf("cloud storage filesystem is nil")
	}
	statFS, ok := cloudFS.(remote.StatFS)
	if !ok {
		return nil, fmt.Errorf("cloud storage backend does not support StatFS")
	}
	if _, ok := cloudFS.(remote.ConditionalUploader); !ok {
		return nil, fmt.Errorf("cloud storage backend does not support conditional write-once manifests")
	}
	return &cloudOffloader{
		fs:                 cloudFS,
		statFS:             statFS,
		monitor:            cfg.Monitor,
		scratchDir:         cfg.ScratchDir,
		progressDir:        cfg.ProgressDir,
		preUploadCompact:   cfg.PreUploadCompact,
		pruneLocalReplicas: cfg.PruneLocalReplicas,
	}, nil
}

func (o *cloudOffloader) offloadSegment(ctx context.Context, group *GroupConfig, segmentSuffix, segmentDir, snapshotID string) error {
	if group.SelfNodeID == "" {
		return fmt.Errorf("cannot offload group %s segment %s: self node ID is empty", group.Metadata.Name, segmentSuffix)
	}
	shards, err := listSegmentShards(segmentDir)
	if err != nil {
		return err
	}
	for _, sh := range shards {
		target := shardOffloadTarget{
			group:         group,
			segmentSuffix: segmentSuffix,
			segmentDir:    segmentDir,
			shardDir:      sh.dir,
			snapshotID:    snapshotID,
			shardID:       sh.id,
		}
		if err := o.offloadShard(ctx, target); err != nil {
			return err
		}
	}
	return nil
}

func (o *cloudOffloader) offloadShard(ctx context.Context, target shardOffloadTarget) error {
	group := target.group
	replicaPrefix := buildReplicaPrefix(group.Catalog, group.Metadata.Name, target.segmentSuffix, target.shardID, group.SelfNodeID)

	committed, err := o.isShardCommitted(ctx, replicaPrefix)
	if err != nil {
		return err
	}
	if committed {
		return nil
	}

	items, partNames, cleanup, err := collectShardUploadItems(ctx, group.Catalog, target.segmentDir, target.shardDir, o.scratchDir, o.preUploadCompact)
	if err != nil {
		return err
	}
	defer cleanup()
	if len(items) == 0 {
		return nil
	}

	progressPath := o.progressFilePath(group.Metadata.Name, target.segmentSuffix, target.shardID)
	progress := &cloudOffloadProgress{
		Group:          group.Metadata.Name,
		Segment:        "seg-" + target.segmentSuffix,
		ShardID:        target.shardID,
		NodeID:         group.SelfNodeID,
		Status:         "UPLOADING",
		CompletedFiles: make(map[string]cloudUploadedFile, len(items)),
	}

	manifestFiles := make([]cloudManifestFile, 0, len(items))
	for i, item := range items {
		progress.Current = item.RelPath
		progress.UpNext = ""
		if i+1 < len(items) {
			progress.UpNext = items[i+1].RelPath
		}

		uploaded, uploadErr := o.uploadAndVerifyFile(ctx, group.CloudStorage.GetTarget(), group.Metadata.Name, item.LocalPath, replicaPrefix+item.RelPath)
		if uploadErr != nil {
			return uploadErr
		}
		progress.CompletedFiles[item.RelPath] = uploaded
		if saveErr := saveCloudOffloadProgress(progressPath, progress); saveErr != nil {
			return saveErr
		}
		manifestFiles = append(manifestFiles, cloudManifestFile{
			Path:           item.RelPath,
			Size:           uploaded.Size,
			ETag:           uploaded.ETag,
			ChecksumCRC32C: uploaded.ChecksumCRC32C,
		})
	}

	manifest := &cloudReplicaManifest{
		SnapshotID:     target.snapshotID,
		Group:          group.Metadata.Name,
		Catalog:        group.Catalog.String(),
		Segment:        "seg-" + target.segmentSuffix,
		ShardID:        target.shardID,
		NodeID:         group.SelfNodeID,
		SchemaRevision: group.Metadata.GetModRevision(),
		Parts:          partNames,
		Files:          manifestFiles,
	}
	if err := commitReplicaManifest(ctx, o.fs, replicaPrefix+"manifests/"+target.snapshotID+".snp", manifest); err != nil {
		return err
	}
	return deleteCloudOffloadProgress(progressPath)
}

func (o *cloudOffloader) isShardCommitted(ctx context.Context, replicaPrefix string) (bool, error) {
	manifests, err := o.fs.List(ctx, replicaPrefix+"manifests/")
	if err != nil {
		return false, fmt.Errorf("list cloud manifests under %q: %w", replicaPrefix, err)
	}
	return len(manifests) > 0, nil
}

func (o *cloudOffloader) uploadAndVerifyFile(ctx context.Context, targetName, groupName, localPath, remoteKey string) (cloudUploadedFile, error) {
	localSize, localCRC, err := computeFileCRC32C(localPath)
	if err != nil {
		return cloudUploadedFile{}, fmt.Errorf("compute CRC32C for %q: %w", localPath, err)
	}
	f, err := os.Open(localPath)
	if err != nil {
		return cloudUploadedFile{}, fmt.Errorf("open %q for cloud upload: %w", localPath, err)
	}
	start := time.Now()
	uploadErr := o.fs.Upload(ctx, remoteKey, f)
	uploadDur := time.Since(start)
	_ = f.Close()
	if o.monitor != nil {
		o.monitor.recordUpload(targetName, groupName, localSize, uploadDur, uploadErr)
	}
	if uploadErr != nil {
		return cloudUploadedFile{}, fmt.Errorf("upload %q: %w", remoteKey, uploadErr)
	}
	info, err := o.statFS.Stat(ctx, remoteKey)
	if err != nil {
		return cloudUploadedFile{}, fmt.Errorf("stat uploaded object %q: %w", remoteKey, err)
	}
	if info.Size != localSize {
		return cloudUploadedFile{}, fmt.Errorf("cloud size mismatch for %q: local=%d remote=%d", remoteKey, localSize, info.Size)
	}
	if info.ChecksumCRC32C != localCRC {
		return cloudUploadedFile{}, fmt.Errorf("cloud CRC32C mismatch for %q: local=%q remote=%q", remoteKey, localCRC, info.ChecksumCRC32C)
	}
	return cloudUploadedFile{
		RemoteKey:      remoteKey,
		Size:           info.Size,
		ETag:           info.ETag,
		ChecksumCRC32C: info.ChecksumCRC32C,
	}, nil
}

func (o *cloudOffloader) progressFilePath(group, segmentSuffix string, shardID uint32) string {
	dir := o.progressDir
	if dir == "" {
		dir = os.TempDir()
	}
	return filepath.Join(dir, fmt.Sprintf("%s_%s_shard-%d_%s", group, segmentSuffix, shardID, cloudOffloadProgressFile))
}

func catalogDirName(catalog commonv1.Catalog) string {
	switch catalog {
	case commonv1.Catalog_CATALOG_MEASURE:
		return "measure"
	case commonv1.Catalog_CATALOG_STREAM:
		return "stream"
	case commonv1.Catalog_CATALOG_TRACE:
		return "trace"
	default:
		return strings.ToLower(catalog.String())
	}
}

func buildReplicaPrefix(catalog commonv1.Catalog, group, segmentSuffix string, shardID uint32, nodeID string) string {
	return fmt.Sprintf("%s/%s/seg-%s/shard-%d/replicas/%s/", catalogDirName(catalog), group, segmentSuffix, shardID, nodeID)
}

func listSegmentShards(segmentDir string) ([]segmentShardDir, error) {
	entries, err := os.ReadDir(segmentDir)
	if err != nil {
		return nil, fmt.Errorf("read segment dir %q: %w", segmentDir, err)
	}
	var shards []segmentShardDir
	for _, entry := range entries {
		if !entry.IsDir() || !strings.HasPrefix(entry.Name(), "shard-") {
			continue
		}
		rawID := strings.TrimPrefix(entry.Name(), "shard-")
		id, parseErr := strconv.ParseUint(rawID, 10, 32)
		if parseErr != nil {
			continue
		}
		shards = append(shards, segmentShardDir{
			id:  uint32(id),
			dir: filepath.Join(segmentDir, entry.Name()),
		})
	}
	sort.Slice(shards, func(i, j int) bool { return shards[i].id < shards[j].id })
	return shards, nil
}

func collectShardUploadItems(
	ctx context.Context,
	catalog commonv1.Catalog,
	segmentDir string,
	shardDir string,
	scratchDir string,
	preUploadCompact bool,
) ([]cloudUploadItem, []string, func(), error) {
	noop := func() {}
	var items []cloudUploadItem

	metaPath := filepath.Join(segmentDir, "metadata")
	if info, err := os.Stat(metaPath); err == nil && !info.IsDir() {
		items = append(items, cloudUploadItem{LocalPath: metaPath, RelPath: "metadata"})
	}

	if err := collectDirFiles(filepath.Join(segmentDir, "sidx"), "sidx", &items); err != nil {
		return nil, nil, noop, err
	}
	if err := collectDirFiles(filepath.Join(shardDir, "sidx"), "shard_sidx", &items); err != nil {
		return nil, nil, noop, err
	}
	if err := collectDirFiles(filepath.Join(shardDir, "idx"), "idx", &items); err != nil {
		return nil, nil, noop, err
	}

	partDirs, err := listShardPartDirs(shardDir)
	if err != nil {
		return nil, nil, noop, err
	}
	effectiveParts, cleanup, err := compactShardParts(ctx, catalog, partDirs, scratchDir, preUploadCompact)
	if err != nil {
		return nil, nil, noop, err
	}

	partNames := make([]string, 0, len(effectiveParts))
	for _, partDir := range effectiveParts {
		partName := filepath.Base(partDir)
		partNames = append(partNames, partName)
		if err := collectDirFiles(partDir, "parts/"+partName, &items); err != nil {
			cleanup()
			return nil, nil, noop, err
		}
	}

	sort.Strings(partNames)
	sort.Slice(items, func(i, j int) bool { return items[i].RelPath < items[j].RelPath })
	return items, partNames, cleanup, nil
}

func listShardPartDirs(shardDir string) ([]string, error) {
	entries, err := os.ReadDir(shardDir)
	if err != nil {
		return nil, fmt.Errorf("read shard dir %q: %w", shardDir, err)
	}
	var parts []string
	for _, entry := range entries {
		if !entry.IsDir() || len(entry.Name()) != 16 {
			continue
		}
		if _, parseErr := strconv.ParseUint(entry.Name(), 16, 64); parseErr != nil {
			continue
		}
		parts = append(parts, filepath.Join(shardDir, entry.Name()))
	}
	sort.Strings(parts)
	return parts, nil
}

func collectDirFiles(rootDir, relPrefix string, items *[]cloudUploadItem) error {
	info, err := os.Stat(rootDir)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return nil
	}
	return filepath.WalkDir(rootDir, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(rootDir, p)
		if err != nil {
			return err
		}
		*items = append(*items, cloudUploadItem{
			LocalPath: p,
			RelPath:   relPrefix + "/" + filepath.ToSlash(rel),
		})
		return nil
	})
}

type noopSegmentVisitor struct{}

func (noopSegmentVisitor) VisitSeries(*timestamp.TimeRange, string, []common.ShardID) error {
	return nil
}

func (noopSegmentVisitor) VisitShard(*timestamp.TimeRange, common.ShardID, string) error {
	return nil
}

func listExpiredSegmentSuffixes(groupDir string, tr timestamp.TimeRange, segInterval storage.IntervalRule) ([]string, error) {
	suffixes, err := storage.VisitSegmentsInTimeRange(groupDir, tr, noopSegmentVisitor{}, segInterval)
	if err != nil {
		return nil, err
	}
	sort.Strings(suffixes)
	return suffixes, nil
}

func (l *lifecycleService) openCloudFS(ctx context.Context, cs *commonv1.CloudStorage) (remote.FS, error) {
	if cs == nil {
		return nil, fmt.Errorf("cloud storage config is nil")
	}
	if l.cloudFSFactory != nil {
		return l.cloudFSFactory(ctx, cs)
	}
	if strings.ToLower(cs.GetProvider()) != "s3" {
		return nil, fmt.Errorf("unsupported cloud storage provider %q", cs.GetProvider())
	}
	s3Path := strings.Trim(cs.GetTarget(), "/")
	if prefix := strings.Trim(cs.GetPrefix(), "/"); prefix != "" {
		s3Path += "/" + prefix
	}
	return remoteaws.NewFSWithContext(ctx, s3Path, &remoteconfig.FsConfig{
		Provider: "s3",
		S3: &remoteconfig.S3Config{
			Endpoint:     l.s3Endpoint,
			Identity:     cs.GetIdentity(),
			UsePathStyle: l.s3UsePathStyle,
		},
	})
}

func (l *lifecycleService) offloadGroupToCloud(
	ctx context.Context,
	group *GroupConfig,
	snapshotDir string,
	tr *timestamp.TimeRange,
) ([]string, error) {
	groupDir := filepath.Join(snapshotDir, group.Metadata.Name)
	if _, err := os.Stat(groupDir); errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	segInterval := storage.MustToIntervalRule(group.SegmentInterval)
	suffixes, err := listExpiredSegmentSuffixes(groupDir, *tr, segInterval)
	if err != nil || len(suffixes) == 0 {
		return nil, err
	}
	cloudFS, err := l.openCloudFS(ctx, group.CloudStorage)
	if err != nil {
		return nil, err
	}
	defer cloudFS.Close()

	offloader, err := newCloudOffloader(cloudFS, cloudOffloadConfig{
		Monitor:            l.cloudMonitor,
		ScratchDir:         l.lifecycleScratchDir,
		ProgressDir:        filepath.Dir(l.progressFilePath),
		PreUploadCompact:   l.preUploadCompact,
		PruneLocalReplicas: l.pruneLocalReplicas,
	})
	if err != nil {
		return nil, err
	}

	targetName := group.CloudStorage.GetTarget()
	if err := l.cloudMonitor.checkCooldown(targetName, group.Metadata.Name); err != nil {
		return nil, err
	}

	segDur := l.calculateTTLDuration(segInterval)
	pendingBytes, oldestSec := computePendingBacklog(groupDir, suffixes)
	_, freeBytes, _ := storage.NewDiskWatermarks().FreePercent(groupDir)
	l.cloudMonitor.recordBacklog(group.Metadata.Name, groupDir, pendingBytes, oldestSec, freeBytes)

	snapshotID := filepath.Base(snapshotDir)
	committed := make([]string, 0, len(suffixes))
	for _, suffix := range suffixes {
		segDir := filepath.Join(groupDir, "seg-"+suffix)
		segStart := time.Now()
		if err := offloader.offloadSegment(ctx, group, suffix, segDir, snapshotID); err != nil {
			return committed, err
		}
		l.cloudMonitor.recordSegmentSLA(group.Metadata.Name, time.Since(segStart), segDur)
		committed = append(committed, suffix)
	}
	_, freeAfter, _ := storage.NewDiskWatermarks().FreePercent(groupDir)
	l.cloudMonitor.recordBacklog(group.Metadata.Name, groupDir, 0, 0, freeAfter)
	return committed, nil
}

func computePendingBacklog(groupDir string, suffixes []string) (totalBytes int64, oldestAgeSec float64) {
	now := time.Now()
	var oldestMod time.Time
	for _, suffix := range suffixes {
		segDir := filepath.Join(groupDir, "seg-"+suffix)
		if info, err := os.Stat(segDir); err == nil {
			if oldestMod.IsZero() || info.ModTime().Before(oldestMod) {
				oldestMod = info.ModTime()
			}
		}
		_ = filepath.WalkDir(segDir, func(_ string, d fs.DirEntry, err error) error {
			if err != nil || d.IsDir() {
				return nil
			}
			if fi, infoErr := d.Info(); infoErr == nil {
				totalBytes += fi.Size()
			}
			return nil
		})
	}
	if !oldestMod.IsZero() {
		if age := now.Sub(oldestMod).Seconds(); age > 0 {
			oldestAgeSec = age
		}
	}
	return totalBytes, oldestAgeSec
}
