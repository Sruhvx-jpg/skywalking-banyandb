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

package cloudoffload_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	"github.com/apache/skywalking-banyandb/banyand/backup/lifecycle"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

const (
	s3InternalErrorXML = `<?xml version="1.0" encoding="UTF-8"?>` +
		`<Error><Code>InternalError</Code><Message>Injected internal server error.</Message></Error>`
	s3AccessDeniedXML = `<?xml version="1.0" encoding="UTF-8"?>` +
		`<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`
)

type cloudUploadedFileJSON struct {
	RemoteKey      string `json:"remote_key"`
	ETag           string `json:"etag,omitempty"`
	ChecksumCRC32C string `json:"checksum_crc32c"`
	Size           int64  `json:"size"`
}

type cloudOffloadProgressJSON struct {
	UpdatedAt      time.Time                        `json:"updated_at,omitempty"`
	CompletedFiles map[string]cloudUploadedFileJSON `json:"completed_files"`
	Catalog        string                           `json:"catalog,omitempty"`
	Group          string                           `json:"group"`
	Segment        string                           `json:"segment"`
	NodeID         string                           `json:"node_id"`
	ReplicaPrefix  string                           `json:"replica_prefix,omitempty"`
	Status         string                           `json:"status"`
	Current        string                           `json:"current,omitempty"`
	UpNext         string                           `json:"upnext,omitempty"`
	RetryCount     int                              `json:"retry_count,omitempty"`
	ShardID        uint32                           `json:"shard_id"`
	Halted         bool                             `json:"halted,omitempty"`
}

type lifecycleRunOpts struct {
	runDir          string
	s3Endpoint      string
	resumeMode      string
	orphanMPUTTL    time.Duration
	scheduledCycles int
	pruneLocal      bool
	nativeLogging   bool
}

func runLifecycleRecovery(node *dataReplicaNode, opts lifecycleRunOpts) (observability.MetricsRegistry, error) {
	args := []string{
		"--grpc-addr", node.dataAddr,
		"--stream-root-path", node.dataRoot,
		"--measure-root-path", node.dataRoot,
		"--trace-root-path", node.dataRoot,
		"--node-discovery-mode=file",
		"--node-discovery-file-path", node.discoveryPath,
		"--progress-file", filepath.Join(opts.runDir, "progress.json"),
		"--report-dir", filepath.Join(opts.runDir, "reports"),
		"--cloud-groups-index-path", node.indexPath,
		"--lifecycle-pre-upload-compact=true",
		"--lifecycle-scratch-dir", node.scratchDir,
		fmt.Sprintf("--lifecycle-prune-local-replicas=%t", opts.pruneLocal),
		"--s3-endpoint", opts.s3Endpoint,
		"--s3-use-path-style=true",
	}
	if opts.resumeMode != "" {
		args = append(args, "--lifecycle-resume-mode="+opts.resumeMode)
	}
	if opts.orphanMPUTTL > 0 {
		args = append(args, "--lifecycle-orphan-mpu-ttl="+opts.orphanMPUTTL.String())
	}
	if opts.nativeLogging {
		args = append(args,
			"--logging-level=info",
			"--logging-native-enabled=true",
			"--logging-native-level=info",
		)
	}
	if opts.scheduledCycles > 0 {
		ports, err := test.AllocateFreePorts(2)
		if err != nil {
			return nil, err
		}
		args = append(args,
			"--schedule", "@every 1s",
			"--max-execution-times", strconv.Itoa(opts.scheduledCycles),
			"--lifecycle-grpc-host", "127.0.0.1",
			"--lifecycle-grpc-port", fmt.Sprintf("%d", ports[0]),
			"--lifecycle-http-port", fmt.Sprintf("%d", ports[1]),
		)
	}

	cmd, reg := lifecycle.NewCommandWithRegistry()
	cmd.SetArgs(args)
	return reg, cmd.Execute()
}

func cloudCheckpointPath(runDir, groupName, segName string, shardID uint32) string {
	segSuffix := strings.TrimPrefix(segName, "seg-")
	return filepath.Join(runDir, fmt.Sprintf("%s_%s_shard-%d_cloud_offload_progress.json", groupName, segSuffix, shardID))
}

func readCloudCheckpoint(cpPath string) (*cloudOffloadProgressJSON, error) {
	raw, err := os.ReadFile(cpPath)
	if err != nil {
		return nil, err
	}
	var cp cloudOffloadProgressJSON
	if err := json.Unmarshal(raw, &cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func writeCloudCheckpoint(cpPath string, cp *cloudOffloadProgressJSON) error {
	if cp.CompletedFiles == nil {
		cp.CompletedFiles = make(map[string]cloudUploadedFileJSON)
	}
	raw, err := json.MarshalIndent(cp, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(cpPath, raw, 0o600)
}

func newDirectS3Client(ctx context.Context) (*s3.Client, error) {
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithSharedConfigFiles([]string{suiteHarness.configPath}),
		awsconfig.WithSharedCredentialsFiles([]string{suiteHarness.credsPath}),
	)
	if err != nil {
		return nil, err
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(suiteHarness.upstreamURL)
		o.UsePathStyle = true
	}), nil
}

func listDirectMPUs(ctx context.Context, client *s3.Client, bucket, prefix string) ([]s3types.MultipartUpload, error) {
	var (
		uploads        []s3types.MultipartUpload
		keyMarker      string
		uploadIDMarker string
	)
	for {
		// MinIO evaluates ListMultipartUploads ?prefix= by exact object key hash rather than directory prefix;
		// list bucket-wide and filter strictly by prefix client-side to inspect real MinIO state accurately.
		in := &s3.ListMultipartUploadsInput{
			Bucket: aws.String(bucket),
		}
		if keyMarker != "" {
			in.KeyMarker = aws.String(keyMarker)
		}
		if uploadIDMarker != "" {
			in.UploadIdMarker = aws.String(uploadIDMarker)
		}
		out, err := client.ListMultipartUploads(ctx, in)
		if err != nil {
			return nil, err
		}
		for _, u := range out.Uploads {
			if prefix == "" || strings.HasPrefix(aws.ToString(u.Key), prefix) {
				uploads = append(uploads, u)
			}
		}
		if !aws.ToBool(out.IsTruncated) {
			return uploads, nil
		}
		keyMarker = aws.ToString(out.NextKeyMarker)
		uploadIDMarker = aws.ToString(out.NextUploadIdMarker)
	}
}

func addCloudMeasureGroup(
	ctx context.Context,
	node *dataReplicaNode,
	groupName string,
	measureName string,
	bucket string,
	cloudPrefix string,
	expectedGroupCount int,
) {
	conn, err := grpchelper.Conn(node.liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { _ = conn.Close() }()

	dayInterval := &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1}
	gClient := databasev1.NewGroupRegistryServiceClient(conn)
	_, err = gClient.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{
		Group: &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: groupName},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: dayInterval,
				Ttl:             dayInterval,
				Stages: []*commonv1.LifecycleStage{{
					Name:            "cold",
					ShardNum:        1,
					SegmentInterval: dayInterval,
					Ttl:             dayInterval,
					Close:           true,
					CloudStorage: &commonv1.CloudStorage{
						Provider: "s3",
						Target:   bucket,
						Prefix:   cloudPrefix,
					},
				}},
			},
		},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	mRegClient := databasev1.NewMeasureRegistryServiceClient(conn)
	_, err = mRegClient.Create(ctx, &databasev1.MeasureRegistryServiceCreateRequest{
		Measure: &databasev1.Measure{
			Metadata: &commonv1.Metadata{
				Group: groupName,
				Name:  measureName,
			},
			Entity: &databasev1.Entity{TagNames: []string{"service"}},
			TagFamilies: []*databasev1.TagFamilySpec{{
				Name: "default",
				Tags: []*databasev1.TagSpec{{
					Name: "service",
					Type: databasev1.TagType_TAG_TYPE_STRING,
				}},
			}},
			Fields: []*databasev1.FieldSpec{{
				Name:              "value",
				FieldType:         databasev1.FieldType_FIELD_TYPE_INT,
				EncodingMethod:    databasev1.EncodingMethod_ENCODING_METHOD_GORILLA,
				CompressionMethod: databasev1.CompressionMethod_COMPRESSION_METHOD_ZSTD,
			}},
			Interval: "1s",
		},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	gomega.Eventually(func(g gomega.Gomega) {
		idx, readErr := cloud.ReadIndex(node.indexPath)
		g.Expect(readErr).NotTo(gomega.HaveOccurred())
		g.Expect(idx.Groups).To(gomega.HaveLen(expectedGroupCount))
	}, 10*time.Second, 50*time.Millisecond).Should(gomega.Succeed())
}

var _ = ginkgo.Describe("I-5 Cloud Offload Crash Recovery & Orphan MPU Cleanup", func() {
	ginkgo.AfterEach(func() {
		suiteHarness.proxy.Reset()
		_ = logger.Init(logger.Logging{Env: "prod", Level: "info"})
	})

	ginkgo.It("resumes mid-upload in auto mode via live MinIO Stat CRC32C and guards stale checkpoints on already-committed shards", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupName   = "i5_auto_resume"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i5-auto-resume")

		replica := startDataCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName, srcParts := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 3, 4, 0)
		gomega.Expect(srcParts).To(gomega.BeNumerically(">=", 3))

		runDir, err := os.MkdirTemp("", "banyandb-i5-auto-run-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(runDir) })

		directFS, err := suiteHarness.newDirectFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		statFS, ok := directFS.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue())

		replicaPrefix := path.Join("measure", groupName, segName, "shard-0", "replicas", replica.nodeID) + "/"
		localSegPath := filepath.Join(replica.dataRoot, "measure", "data", groupName, segName)
		cpPath := cloudCheckpointPath(runDir, groupName, segName, 0)

		// Run 1: allow first 2 object PUTs, then fail PUT #3 (and all SDK retries) with HTTP 500.
		var putCounter atomic.Int32
		suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
			if r.Method == http.MethodPut && strings.Contains(r.URL.Path, cloudPrefix) {
				if putCounter.Add(1) >= 3 {
					return faultAction{
						shortCircuitStatus: http.StatusInternalServerError,
						shortCircuitBody:   s3InternalErrorXML,
					}
				}
			}
			return faultAction{}
		})

		_, err = runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir,
			s3Endpoint:      suiteHarness.proxy.URL(),
			resumeMode:      "auto",
			pruneLocal:      true,
			scheduledCycles: 1,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		cp, err := readCloudCheckpoint(cpPath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(cp.CompletedFiles).To(gomega.HaveLen(2), "checkpoint must record exactly the 2 completed files")
		gomega.Expect(cp.Halted).To(gomega.BeFalse())

		manifests, err := directFS.List(ctx, replicaPrefix+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests).To(gomega.BeEmpty(), "0 .snp manifests may commit after mid-upload failure")

		_, localStatErr := os.Stat(localSegPath)
		gomega.Expect(localStatErr).NotTo(gomega.HaveOccurred(), "local segment must remain intact even with prune=true")

		completedHTTPPaths := make(map[string]bool, len(cp.CompletedFiles))
		for _, entry := range cp.CompletedFiles {
			fullPath := "/" + path.Join(suiteHarness.bucket, cloudPrefix, entry.RemoteKey)
			completedHTTPPaths[fullPath] = true
		}

		// Run 2: reset proxy and resume in auto mode with same runDir and prune=true.
		suiteHarness.proxy.Reset()
		_, err = runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir,
			s3Endpoint:      suiteHarness.proxy.URL(),
			resumeMode:      "auto",
			pruneLocal:      true,
			scheduledCycles: 0,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		headCounts := make(map[string]int, len(completedHTTPPaths))
		putCounts := make(map[string]int, len(completedHTTPPaths))
		var remainingFilePUTs, manifestPUTs int
		for _, req := range suiteHarness.proxy.Requests() {
			if completedHTTPPaths[req.Path] {
				if req.Method == http.MethodHead {
					headCounts[req.Path]++
				}
				if req.Method == http.MethodPut {
					putCounts[req.Path]++
				}
				continue
			}
			if req.Method == http.MethodPut {
				if strings.Contains(req.Path, "/manifests/") && strings.HasSuffix(req.Path, ".snp") {
					manifestPUTs++
				} else {
					remainingFilePUTs++
				}
			}
		}
		for p := range completedHTTPPaths {
			gomega.Expect(headCounts[p]).To(gomega.BeNumerically(">=", 1), "resumed key %s must be HEAD-verified via Stat", p)
			gomega.Expect(putCounts[p]).To(gomega.Equal(0), "resumed key %s must NOT be re-uploaded on auto resume", p)
		}
		gomega.Expect(remainingFilePUTs).To(gomega.BeNumerically(">", 0), "remaining unuploaded files must be PUT on resume")
		gomega.Expect(manifestPUTs).To(gomega.Equal(1), "exactly 1 .snp manifest PUT expected on commit")

		_, localStatErr = os.Stat(localSegPath)
		gomega.Expect(os.IsNotExist(localStatErr)).To(gomega.BeTrue(), "local segment must be pruned after resume commit")
		_, cpStatErr := os.Stat(cpPath)
		gomega.Expect(os.IsNotExist(cpStatErr)).To(gomega.BeTrue(), "checkpoint must be deleted after commit")

		manifests, err = directFS.List(ctx, replicaPrefix+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests).To(gomega.HaveLen(1))
		manifest, origManifestBytes := downloadReplicaManifest(ctx, directFS, manifests[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefix, manifest)

		// Stale-checkpoint guard: re-materialize the same already-committed segment on disk, write a stale
		// checkpoint for it, and run lifecycle in restart mode -> deletes stale checkpoint with 0 PUTs and 0 DELETEs.
		reseededSeg, _ := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 1, 2, 500)
		gomega.Expect(reseededSeg).To(gomega.Equal(segName))

		gomega.Expect(writeCloudCheckpoint(cpPath, &cloudOffloadProgressJSON{
			Catalog:       "measure",
			Group:         groupName,
			Segment:       segName,
			ShardID:       0,
			NodeID:        replica.nodeID,
			ReplicaPrefix: replicaPrefix,
			Status:        "UPLOADING",
			RetryCount:    2,
		})).To(gomega.Succeed())

		suiteHarness.proxy.Reset()
		_, err = runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir,
			s3Endpoint:      suiteHarness.proxy.URL(),
			resumeMode:      "restart",
			pruneLocal:      true,
			scheduledCycles: 0,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		for _, req := range suiteHarness.proxy.Requests() {
			gomega.Expect(req.Method).NotTo(gomega.Equal(http.MethodPut), "already-committed shard must issue 0 PUTs in restart mode")
			gomega.Expect(req.Method).NotTo(gomega.Equal(http.MethodDelete), "already-committed shard must issue 0 DELETEs in restart mode")
			gomega.Expect(req.Method).NotTo(gomega.Equal(http.MethodPost), "already-committed shard must issue 0 POSTs in restart mode")
		}
		_, cpStatErr = os.Stat(cpPath)
		gomega.Expect(os.IsNotExist(cpStatErr)).To(gomega.BeTrue(), "stale checkpoint on already-committed shard must be deleted")

		_, afterManifestBytes := downloadReplicaManifest(ctx, directFS, manifests[0])
		gomega.Expect(afterManifestBytes).To(gomega.Equal(origManifestBytes))
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefix, manifest)
	})

	ginkgo.It("purges real >16 MiB orphan MPUs in restart mode with trailing-slash sibling isolation and preserves checkpoint on ListParts 403", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupName   = "i5_restart_mpu"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i5-restart-mpu")

		replica := startDataCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName, _ := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 2, 3, 100)

		runDir, err := os.MkdirTemp("", "banyandb-i5-restart-run-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(runDir) })

		proxiedFS, err := suiteHarness.newProxiedFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		directFS, err := suiteHarness.newDirectFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		statFS, ok := directFS.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue())
		s3Client, err := newDirectS3Client(ctx)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		// Use the real replica nodeID and a sibling nodeID with the same non-slash prefix (<nodeID>0),
		// mirroring the exact node-1/ vs node-10/ trailing-slash isolation boundary.
		replicaPrefix := path.Join("measure", groupName, segName, "shard-0", "replicas", replica.nodeID) + "/"
		siblingNodeID := replica.nodeID + "0"
		siblingPrefix := path.Join("measure", groupName, segName, "shard-0", "replicas", siblingNodeID) + "/"
		fullReplicaBucketPrefix := path.Join(cloudPrefix, replicaPrefix) + "/"
		fullSiblingBucketPrefix := path.Join(cloudPrefix, siblingPrefix) + "/"

		// Helper to seed a REAL uncommitted >16 MiB MPU on MinIO via s3FS.Upload by injecting 500 on partNumber=2
		// and 403 on transfermanager's DELETE ?uploadId=... cleanup attempt.
		seedOrphanLargeMPU := func(relKey string) {
			suiteHarness.proxy.Reset()
			suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
				if r.Method == http.MethodPut && r.URL.Query().Get("partNumber") == "2" {
					return faultAction{
						shortCircuitStatus: http.StatusInternalServerError,
						shortCircuitBody:   s3InternalErrorXML,
					}
				}
				if r.Method == http.MethodDelete && r.URL.Query().Has("uploadId") {
					return faultAction{
						shortCircuitStatus: http.StatusForbidden,
						shortCircuitBody:   s3AccessDeniedXML,
					}
				}
				return faultAction{}
			})
			payload := deterministicPayload(largePayloadSize, 7)
			upErr := proxiedFS.Upload(ctx, relKey, bytes.NewReader(payload))
			gomega.Expect(upErr).To(gomega.HaveOccurred())
		}

		// Seed >16 MiB orphan MPU under replica prefix + staged file under replica prefix.
		seedOrphanLargeMPU(replicaPrefix + "parts/orphan-1.bin")
		stagedKey := replicaPrefix + "parts/stale-staged.bin"
		gomega.Expect(directFS.Upload(ctx, stagedKey, bytes.NewReader([]byte("stale-replica-bytes")))).To(gomega.Succeed())

		// Seed sibling active MPU + staged file under sibling prefix (<nodeID>0/).
		siblingMPUKey := path.Join(cloudPrefix, siblingPrefix, "parts/sibling-active.bin")
		siblingCreateOut, err := s3Client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(suiteHarness.bucket),
			Key:    aws.String(siblingMPUKey),
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		siblingUploadID := aws.ToString(siblingCreateOut.UploadId)
		ginkgo.DeferCleanup(func() {
			_, _ = s3Client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
				Bucket:   aws.String(suiteHarness.bucket),
				Key:      aws.String(siblingMPUKey),
				UploadId: aws.String(siblingUploadID),
			})
		})
		siblingStagedKey := siblingPrefix + "parts/sibling-keep.bin"
		gomega.Expect(directFS.Upload(ctx, siblingStagedKey, bytes.NewReader([]byte("sibling-untouched")))).To(gomega.Succeed())

		// Also create a second active MPU under replicaPrefix so both the direct AbortIncompleteUploads
		// check and lifecycle restart Step A encounter an active MPU under ListParts 403.
		secondReplicaMPUKey := path.Join(cloudPrefix, replicaPrefix, "parts/orphan-2.bin")
		_, err = s3Client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(suiteHarness.bucket),
			Key:    aws.String(secondReplicaMPUKey),
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		// Confirm real MinIO ListMultipartUploads sees both replica and sibling MPUs.
		replicaMPUs, err := listDirectMPUs(ctx, s3Client, suiteHarness.bucket, fullReplicaBucketPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(replicaMPUs).To(gomega.HaveLen(2))

		siblingMPUs, err := listDirectMPUs(ctx, s3Client, suiteHarness.bucket, fullSiblingBucketPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(siblingMPUs).To(gomega.HaveLen(1))
		gomega.Expect(aws.ToString(siblingMPUs[0].UploadId)).To(gomega.Equal(siblingUploadID))

		// Pre-seed interrupted checkpoint so lifecycle executes restart recovery.
		cpPath := cloudCheckpointPath(runDir, groupName, segName, 0)
		gomega.Expect(writeCloudCheckpoint(cpPath, &cloudOffloadProgressJSON{
			Catalog:       "measure",
			Group:         groupName,
			Segment:       segName,
			ShardID:       0,
			NodeID:        replica.nodeID,
			ReplicaPrefix: replicaPrefix,
			Status:        "UPLOADING",
		})).To(gomega.Succeed())

		// Step A (Failed cleanup): inject 403 AccessDenied on ListParts (GET with uploadId query param).
		listParts403Rule := func(r *http.Request) faultAction {
			if r.Method == http.MethodGet && r.URL.Query().Has("uploadId") {
				return faultAction{
					shortCircuitStatus: http.StatusForbidden,
					shortCircuitBody:   s3AccessDeniedXML,
				}
			}
			return faultAction{}
		}
		suiteHarness.proxy.Reset()
		suiteHarness.proxy.SetRule(listParts403Rule)

		// Direct AbortIncompleteUploads check proves exact ErrCleanupPermissionDenied propagation.
		cleaner, ok := proxiedFS.(remote.IncompleteUploadCleaner)
		gomega.Expect(ok).To(gomega.BeTrue())
		abortErr := cleaner.AbortIncompleteUploads(ctx, replicaPrefix, 0)
		gomega.Expect(errors.Is(abortErr, remote.ErrCleanupPermissionDenied)).To(gomega.BeTrue(), "expected ErrCleanupPermissionDenied, got: %v", abortErr)

		// Full lifecycle restart run under ListParts 403 must retain checkpoint and issue 0 replacement PUTs.
		suiteHarness.proxy.Reset()
		suiteHarness.proxy.SetRule(listParts403Rule)

		stepAReg, err := runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir,
			s3Endpoint:      suiteHarness.proxy.URL(),
			resumeMode:      "restart",
			pruneLocal:      true,
			scheduledCycles: 1,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		for _, req := range suiteHarness.proxy.Requests() {
			gomega.Expect(req.Method).NotTo(gomega.Equal(http.MethodPut), "failed restart cleanup must issue 0 replacement PUTs")
		}
		retainedCP, err := readCloudCheckpoint(cpPath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "checkpoint must be retained after failed restart cleanup")
		gomega.Expect(retainedCP.RetryCount).To(gomega.Equal(1))

		// Staged file must NOT have been deleted while MPU abort verification failed.
		_, err = statFS.Stat(ctx, stagedKey)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		stepAMetrics := scrapePrometheusMetrics(stepAReg)
		permErrCount, found := findMetricValue(stepAMetrics, "banyandb_lifecycle_orphan_mpu_cleanup_errors_total",
			fmt.Sprintf(`target="%s"`, suiteHarness.bucket),
			fmt.Sprintf(`group="%s"`, groupName),
			`reason="permission_denied"`,
		)
		gomega.Expect(found).To(gomega.BeTrue(), "expected permission_denied cleanup error metric in:\n%s", stepAMetrics)
		gomega.Expect(permErrCount).To(gomega.Equal(1.0))

		// Step B (Verified purge + sibling isolation): seed a fresh >16 MiB orphan MPU under replicaPrefix,
		// reset proxy, and run lifecycle in restart mode.
		seedOrphanLargeMPU(replicaPrefix + "parts/orphan-3.bin")
		replicaMPUs, err = listDirectMPUs(ctx, s3Client, suiteHarness.bucket, fullReplicaBucketPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(replicaMPUs).To(gomega.HaveLen(1))

		suiteHarness.proxy.Reset()
		stepBReg, err := runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir,
			s3Endpoint:      suiteHarness.proxy.URL(),
			resumeMode:      "restart",
			pruneLocal:      true,
			scheduledCycles: 0,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		// Replica prefix must now have 0 active MPUs, staged stale file deleted, manifest committed, local segment pruned.
		replicaMPUs, err = listDirectMPUs(ctx, s3Client, suiteHarness.bucket, fullReplicaBucketPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(replicaMPUs).To(gomega.BeEmpty(), "all orphan MPUs under replica prefix must be aborted")

		_, stagedStatErr := statFS.Stat(ctx, stagedKey)
		gomega.Expect(isNotFoundErr(stagedStatErr)).To(gomega.BeTrue(), "staged file under replica prefix must be deleted, got: %v", stagedStatErr)

		manifests, err := directFS.List(ctx, replicaPrefix+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests).To(gomega.HaveLen(1))
		manifest, _ := downloadReplicaManifest(ctx, directFS, manifests[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefix, manifest)

		localSegPath := filepath.Join(replica.dataRoot, "measure", "data", groupName, segName)
		_, localStatErr := os.Stat(localSegPath)
		gomega.Expect(os.IsNotExist(localStatErr)).To(gomega.BeTrue())
		_, cpStatErr := os.Stat(cpPath)
		gomega.Expect(os.IsNotExist(cpStatErr)).To(gomega.BeTrue())

		stepBMetrics := scrapePrometheusMetrics(stepBReg)
		abortedCount, found := findMetricValue(stepBMetrics, "banyandb_lifecycle_orphan_mpu_aborted_total",
			fmt.Sprintf(`target="%s"`, suiteHarness.bucket),
			fmt.Sprintf(`group="%s"`, groupName),
		)
		gomega.Expect(found).To(gomega.BeTrue(), "expected orphan MPU aborted metric in:\n%s", stepBMetrics)
		gomega.Expect(abortedCount).To(gomega.Equal(1.0))

		// Sibling prefix (<nodeID>0/) active MPU and staged object MUST remain 100% untouched.
		siblingMPUs, err = listDirectMPUs(ctx, s3Client, suiteHarness.bucket, fullSiblingBucketPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(siblingMPUs).To(gomega.HaveLen(1))
		gomega.Expect(aws.ToString(siblingMPUs[0].UploadId)).To(gomega.Equal(siblingUploadID))

		sibInfo, err := statFS.Stat(ctx, siblingStagedKey)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "sibling staged object must remain untouched")
		gomega.Expect(sibInfo.Size).To(gomega.Equal(int64(len("sibling-untouched"))))
	})

	ginkgo.It("isolates halt-and-alert per group across 2 cycles and emits Prometheus counter and _monitoring_log LIFECYCLE.CLOUD-RECOVERY", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupA      = "i5_halt_group_a"
			groupB      = "i5_halt_group_b"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i5-halt-isolate")

		replica := startNativeLogCloudReplica(groupA, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)
		addCloudMeasureGroup(ctx, replica, groupB, measureName, suiteHarness.bucket, cloudPrefix, 2)

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segNameA, _ := seedExpiredMeasureBatches(ctx, replica, groupA, measureName, tenDaysAgo, 2, 3, 0)
		segNameB1, _ := seedExpiredMeasureBatches(ctx, replica, groupB, measureName, tenDaysAgo, 2, 3, 100)

		runDir, err := os.MkdirTemp("", "banyandb-i5-halt-run-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(runDir) })

		replicaPrefixA := path.Join("measure", groupA, segNameA, "shard-0", "replicas", replica.nodeID) + "/"
		replicaPrefixB1 := path.Join("measure", groupB, segNameB1, "shard-0", "replicas", replica.nodeID) + "/"
		cpPathA := cloudCheckpointPath(runDir, groupA, segNameA, 0)
		gomega.Expect(writeCloudCheckpoint(cpPathA, &cloudOffloadProgressJSON{
			Catalog:       "measure",
			Group:         groupA,
			Segment:       segNameA,
			ShardID:       0,
			NodeID:        replica.nodeID,
			ReplicaPrefix: replicaPrefixA,
			Status:        "UPLOADING",
		})).To(gomega.Succeed())

		directFS, err := suiteHarness.newDirectFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		statFS, ok := directFS.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue())

		// Cycle 1: groupA halts with 0 PUTs; groupB offloads, commits .snp, and prunes cleanly.
		cycle1Reg, err := runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir,
			s3Endpoint:      suiteHarness.proxy.URL(),
			resumeMode:      "halt-and-alert",
			pruneLocal:      true,
			scheduledCycles: 1,
			nativeLogging:   true,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodPut {
				gomega.Expect(req.Path).NotTo(gomega.ContainSubstring("/measure/"+groupA+"/"), "halted groupA must issue 0 PUTs")
			}
		}

		segPathA := filepath.Join(replica.dataRoot, "measure", "data", groupA, segNameA)
		segPathB1 := filepath.Join(replica.dataRoot, "measure", "data", groupB, segNameB1)
		_, statErrA := os.Stat(segPathA)
		gomega.Expect(statErrA).NotTo(gomega.HaveOccurred(), "halted groupA local segment must be retained")
		_, statErrB1 := os.Stat(segPathB1)
		gomega.Expect(os.IsNotExist(statErrB1)).To(gomega.BeTrue(), "healthy groupB segment 1 must be pruned")

		cpA, err := readCloudCheckpoint(cpPathA)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(cpA.Halted).To(gomega.BeTrue())
		gomega.Expect(cpA.Status).To(gomega.Equal("HALTED"))

		// Legacy progress.json must be cleared so groupA's halt does not wedge groupB on Cycle 2.
		_, legacyStatErr := os.Stat(filepath.Join(runDir, "progress.json"))
		gomega.Expect(os.IsNotExist(legacyStatErr)).To(gomega.BeTrue(), "legacy progress.json must be removed when only halted cloud groups remain")

		manifestsB1, err := directFS.List(ctx, replicaPrefixB1+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifestsB1).To(gomega.HaveLen(1))
		manifestB1, _ := downloadReplicaManifest(ctx, directFS, manifestsB1[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefixB1, manifestB1)

		cycle1Metrics := scrapePrometheusMetrics(cycle1Reg)
		interruptedVal, found := findMetricValue(cycle1Metrics, "banyandb_lifecycle_interrupted_session_total",
			fmt.Sprintf(`group="%s"`, groupA),
			fmt.Sprintf(`segment="%s"`, segNameA),
			`mode="halt-and-alert"`,
		)
		gomega.Expect(found).To(gomega.BeTrue(), "expected interrupted_session_total for groupA in:\n%s", cycle1Metrics)
		gomega.Expect(interruptedVal).To(gomega.Equal(1.0))

		// Cycle 2: seed a 2nd expired segment into groupB and run with the SAME runDir.
		// Proves groupB continues offloading and pruning without being wedged by groupA's halt.
		elevenDaysAgo := tenDaysAgo.Add(-24 * time.Hour)
		segNameB2, _ := seedExpiredMeasureBatches(ctx, replica, groupB, measureName, elevenDaysAgo, 2, 3, 200)
		gomega.Expect(segNameB2).NotTo(gomega.Equal(segNameB1))

		suiteHarness.proxy.Reset()
		_, err = runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir,
			s3Endpoint:      suiteHarness.proxy.URL(),
			resumeMode:      "halt-and-alert",
			pruneLocal:      true,
			scheduledCycles: 1,
			nativeLogging:   true,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodPut {
				gomega.Expect(req.Path).NotTo(gomega.ContainSubstring("/measure/"+groupA+"/"), "halted groupA must still issue 0 PUTs on Cycle 2")
			}
		}

		replicaPrefixB2 := path.Join("measure", groupB, segNameB2, "shard-0", "replicas", replica.nodeID) + "/"
		manifestsB2, err := directFS.List(ctx, replicaPrefixB2+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifestsB2).To(gomega.HaveLen(1))
		manifestB2, _ := downloadReplicaManifest(ctx, directFS, manifestsB2[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefixB2, manifestB2)

		segPathB2 := filepath.Join(replica.dataRoot, "measure", "data", groupB, segNameB2)
		_, statErrB2 := os.Stat(segPathB2)
		gomega.Expect(os.IsNotExist(statErrB2)).To(gomega.BeTrue(), "groupB segment 2 must be pruned on Cycle 2")
		_, statErrA = os.Stat(segPathA)
		gomega.Expect(statErrA).NotTo(gomega.HaveOccurred(), "groupA local segment must remain retained after Cycle 2")

		// Verify _monitoring_log contains LIFECYCLE.CLOUD-RECOVERY error row for groupA.
		conn, err := grpchelper.Conn(replica.liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { _ = conn.Close() }()

		gomega.Eventually(func(g gomega.Gomega) {
			rows, queryErr := queryMonitoringLogs(conn)
			g.Expect(queryErr).NotTo(gomega.HaveOccurred())

			recoveryRows := filterLogRows(rows, "LIFECYCLE.CLOUD-RECOVERY")
			var matched bool
			for _, r := range recoveryRows {
				if r.tags["level"] == "error" &&
					r.fields["group"] == groupA &&
					r.fields["segment"] == segNameA &&
					r.fields["mode"] == "halt-and-alert" {
					g.Expect(r.fields["op_id"]).NotTo(gomega.BeEmpty())
					g.Expect(r.fields).To(gomega.HaveKey("duration"))
					matched = true
					break
				}
			}
			g.Expect(matched).To(gomega.BeTrue(), "expected LIFECYCLE.CLOUD-RECOVERY halt-and-alert error row for %s/%s in _monitoring_log", groupA, segNameA)
		}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())
	})

	ginkgo.It("preserves fresh active MPUs under 24h TTL sweep and degrades non-fatally with warning log on 403 ListMultipartUploads", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupName   = "i5_orphan_sweep"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i5-orphan-sweep")

		replica := startNativeLogCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		directFS, err := suiteHarness.newDirectFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		statFS, ok := directFS.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue())
		s3Client, err := newDirectS3Client(ctx)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		// Seed a fresh active MPU under the test prefix.
		freshMPUKey := path.Join(cloudPrefix, "measure", groupName, "fresh-live-upload.bin")
		createOut, err := s3Client.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{
			Bucket: aws.String(suiteHarness.bucket),
			Key:    aws.String(freshMPUKey),
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		freshUploadID := aws.ToString(createOut.UploadId)
		ginkgo.DeferCleanup(func() {
			_, _ = s3Client.AbortMultipartUpload(context.Background(), &s3.AbortMultipartUploadInput{
				Bucket:   aws.String(suiteHarness.bucket),
				Key:      aws.String(freshMPUKey),
				UploadId: aws.String(freshUploadID),
			})
		})

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName1, _ := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 2, 3, 0)

		runDir1, err := os.MkdirTemp("", "banyandb-i5-sweep-p1-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(runDir1) })

		// Pass 1: scheduled 1-shot offload with --lifecycle-orphan-mpu-ttl=24h.
		// Sweep runs ListMultipartUploads, preserves fresh live MPU, and segment offload commits + prunes.
		_, err = runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir1,
			s3Endpoint:      suiteHarness.proxy.URL(),
			orphanMPUTTL:    24 * time.Hour,
			pruneLocal:      true,
			scheduledCycles: 1,
			nativeLogging:   true,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var sawListMPUs bool
		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodGet && req.Query.Has("uploads") {
				sawListMPUs = true
			}
		}
		gomega.Expect(sawListMPUs).To(gomega.BeTrue(), "scheduled run must execute ListMultipartUploads sweep")

		activeMPUs, err := listDirectMPUs(ctx, s3Client, suiteHarness.bucket, cloudPrefix+"/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(activeMPUs).To(gomega.HaveLen(1))
		gomega.Expect(aws.ToString(activeMPUs[0].UploadId)).To(gomega.Equal(freshUploadID), "fresh live MPU must NOT be aborted under 24h TTL")

		replicaPrefix1 := path.Join("measure", groupName, segName1, "shard-0", "replicas", replica.nodeID) + "/"
		manifests1, err := directFS.List(ctx, replicaPrefix1+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests1).To(gomega.HaveLen(1))
		manifest1, _ := downloadReplicaManifest(ctx, directFS, manifests1[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefix1, manifest1)

		_, statErr1 := os.Stat(filepath.Join(replica.dataRoot, "measure", "data", groupName, segName1))
		gomega.Expect(os.IsNotExist(statErr1)).To(gomega.BeTrue())

		// Pass 2: inject 403 AccessDenied on GET ?uploads (ListMultipartUploads).
		// Segment offload must STILL commit .snp & prune local disk, and _monitoring_log records warn.
		elevenDaysAgo := tenDaysAgo.Add(-24 * time.Hour)
		segName2, _ := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, elevenDaysAgo, 2, 3, 100)

		runDir2, err := os.MkdirTemp("", "banyandb-i5-sweep-p2-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(runDir2) })

		suiteHarness.proxy.Reset()
		suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
			if r.Method == http.MethodGet && r.URL.Query().Has("uploads") {
				return faultAction{
					shortCircuitStatus: http.StatusForbidden,
					shortCircuitBody:   s3AccessDeniedXML,
				}
			}
			return faultAction{}
		})

		pass2Reg, err := runLifecycleRecovery(replica, lifecycleRunOpts{
			runDir:          runDir2,
			s3Endpoint:      suiteHarness.proxy.URL(),
			orphanMPUTTL:    24 * time.Hour,
			pruneLocal:      true,
			scheduledCycles: 1,
			nativeLogging:   true,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var saw403Uploads bool
		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodGet && req.Query.Has("uploads") && req.StatusCode == http.StatusForbidden {
				saw403Uploads = true
			}
		}
		gomega.Expect(saw403Uploads).To(gomega.BeTrue(), "proxy must have injected 403 on ListMultipartUploads")

		replicaPrefix2 := path.Join("measure", groupName, segName2, "shard-0", "replicas", replica.nodeID) + "/"
		manifests2, err := directFS.List(ctx, replicaPrefix2+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests2).To(gomega.HaveLen(1))
		manifest2, _ := downloadReplicaManifest(ctx, directFS, manifests2[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefix2, manifest2)

		_, statErr2 := os.Stat(filepath.Join(replica.dataRoot, "measure", "data", groupName, segName2))
		gomega.Expect(os.IsNotExist(statErr2)).To(gomega.BeTrue(), "403 on orphan sweep must not block segment offload or pruning")

		pass2Metrics := scrapePrometheusMetrics(pass2Reg)
		sweepPermErr, found := findMetricValue(pass2Metrics, "banyandb_lifecycle_orphan_mpu_cleanup_errors_total",
			fmt.Sprintf(`target="%s"`, suiteHarness.bucket),
			fmt.Sprintf(`group="%s"`, groupName),
			`reason="permission_denied"`,
		)
		gomega.Expect(found).To(gomega.BeTrue(), "expected permission_denied sweep error counter in:\n%s", pass2Metrics)
		gomega.Expect(sweepPermErr).To(gomega.Equal(1.0))

		conn, err := grpchelper.Conn(replica.liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { _ = conn.Close() }()

		gomega.Eventually(func(g gomega.Gomega) {
			rows, queryErr := queryMonitoringLogs(conn)
			g.Expect(queryErr).NotTo(gomega.HaveOccurred())

			recoveryRows := filterLogRows(rows, "LIFECYCLE.CLOUD-RECOVERY")
			var matched bool
			for _, r := range recoveryRows {
				if r.tags["level"] == "warn" &&
					r.fields["mode"] == "scheduled-sweep" &&
					r.fields["group"] == groupName &&
					strings.Contains(r.tags["message"], "s3:ListBucketMultipartUploads") {
					g.Expect(r.fields["op_id"]).NotTo(gomega.BeEmpty())
					matched = true
					break
				}
			}
			g.Expect(matched).To(gomega.BeTrue(), "expected LIFECYCLE.CLOUD-RECOVERY warn mentioning s3:ListBucketMultipartUploads in _monitoring_log")
		}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())
	})
})
