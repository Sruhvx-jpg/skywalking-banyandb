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
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	"github.com/apache/skywalking-banyandb/banyand/backup/lifecycle"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
)

type manifestFileJSON struct {
	Path           string `json:"path"`
	ChecksumCRC32C string `json:"checksum_crc32c"`
	ETag           string `json:"etag,omitempty"`
	Size           int64  `json:"size"`
}

type replicaManifestJSON struct {
	SnapshotID     string             `json:"snapshot_id"`
	Group          string             `json:"group"`
	Catalog        string             `json:"catalog"`
	Segment        string             `json:"segment"`
	NodeID         string             `json:"node_id"`
	Parts          []string           `json:"parts"`
	Files          []manifestFileJSON `json:"files"`
	SchemaRevision int64              `json:"schema_revision"`
	ShardID        uint32             `json:"shard_id"`
}

type dataReplicaNode struct {
	closeFn       func()
	dataAddr      string
	liaisonAddr   string
	nodeID        string
	dataRoot      string
	discoveryPath string
	indexPath     string
	scratchDir    string
}

func startDataCloudReplica(groupName, measureName, bucket, cloudPrefix string) *dataReplicaNode {
	metaDir, err := os.MkdirTemp("", "banyandb-i2-replica-meta-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	dfWriter := setup.NewDiscoveryFileWriter(metaDir)
	clusterCfg := setup.PropertyClusterConfig(dfWriter)

	indexPath := filepath.Join(metaDir, cloud.DefaultCloudGroupsIndexFile)
	scratchDir := filepath.Join(metaDir, "scratch")

	dataAddr, dataRoot, _, closeData := setup.DataNodeWithAddrAndDir(
		clusterCfg,
		"--measure-flush-timeout=0s",
		"--measure-max-fan-out-size=1B",
		"--cloud-groups-index-path="+indexPath,
	)

	liaisonAddr, closeLiaison := setup.LiaisonNode(clusterCfg)

	_, dataPort, err := net.SplitHostPort(dataAddr)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	node := &dataReplicaNode{
		dataAddr:      dataAddr,
		liaisonAddr:   liaisonAddr,
		nodeID:        "127.0.0.1:" + dataPort,
		dataRoot:      dataRoot,
		discoveryPath: dfWriter.Path(),
		indexPath:     indexPath,
		scratchDir:    scratchDir,
		closeFn: func() {
			closeLiaison()
			closeData()
			_ = os.RemoveAll(metaDir)
		},
	}

	ctx := context.Background()
	conn, err := grpchelper.Conn(liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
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
		idx, readErr := cloud.ReadIndex(indexPath)
		g.Expect(readErr).NotTo(gomega.HaveOccurred())
		g.Expect(idx.Groups).To(gomega.HaveLen(1))
		g.Expect(idx.Groups[0].Name).To(gomega.Equal(groupName))
	}, 10*time.Second, 50*time.Millisecond).Should(gomega.Succeed())

	return node
}

func seedExpiredMeasureBatches(
	ctx context.Context,
	node *dataReplicaNode,
	groupName string,
	measureName string,
	baseTime time.Time,
	batches int,
	rowsPerBatch int,
	startOffset int,
) (segDirName string, partCount int) {
	conn, err := grpchelper.Conn(node.liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	defer func() { _ = conn.Close() }()

	mWriteClient := measurev1.NewMeasureServiceClient(conn)
	dataDir := filepath.Join(node.dataRoot, "measure", "data", groupName)

	for batch := 0; batch < batches; batch++ {
		batchIdx := batch
		gomega.Eventually(func(g gomega.Gomega) {
			writeErr := writeMeasureBatch(ctx, mWriteClient, groupName, measureName, baseTime, startOffset+batchIdx*rowsPerBatch, rowsPerBatch)
			g.Expect(writeErr).NotTo(gomega.HaveOccurred())
		}, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())

		wantParts := batch + 1
		wantRows := uint64((batch + 1) * rowsPerBatch)
		gomega.Eventually(func(g gomega.Gomega) {
			parts, findErr := findSealedPartDirs(dataDir)
			g.Expect(findErr).NotTo(gomega.HaveOccurred())
			g.Expect(len(parts)).To(gomega.BeNumerically(">=", wantParts))
			var flushed uint64
			for _, p := range parts {
				rows, countErr := readDiskPartTotalCount(p)
				g.Expect(countErr).NotTo(gomega.HaveOccurred())
				flushed += rows
			}
			g.Expect(flushed).To(gomega.Equal(wantRows))
		}, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())
	}

	parts, err := findSealedPartDirs(dataDir)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	segDirs, err := filepath.Glob(filepath.Join(dataDir, "seg-*"))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	gomega.Expect(segDirs).To(gomega.HaveLen(1))
	return filepath.Base(segDirs[0]), len(parts)
}

func runLifecycleOffload(
	node *dataReplicaNode,
	s3Endpoint string,
	pruneLocal bool,
	scheduledOneShot bool,
) error {
	runDir, err := os.MkdirTemp("", "banyandb-i2-lifecycle-run-")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(runDir) }()

	args := []string{
		"--grpc-addr", node.dataAddr,
		"--stream-root-path", node.dataRoot,
		"--measure-root-path", node.dataRoot,
		"--trace-root-path", node.dataRoot,
		"--node-discovery-mode=file",
		"--node-discovery-file-path", node.discoveryPath,
		"--progress-file", filepath.Join(runDir, "progress.json"),
		"--report-dir", filepath.Join(runDir, "reports"),
		"--cloud-groups-index-path", node.indexPath,
		"--lifecycle-pre-upload-compact=true",
		"--lifecycle-scratch-dir", node.scratchDir,
		fmt.Sprintf("--lifecycle-prune-local-replicas=%t", pruneLocal),
		"--s3-endpoint", s3Endpoint,
		"--s3-use-path-style=true",
	}

	if scheduledOneShot {
		ports, portErr := test.AllocateFreePorts(2)
		if portErr != nil {
			return portErr
		}
		args = append(args,
			"--schedule", "@every 1s",
			"--max-execution-times", "1",
			"--lifecycle-grpc-host", "127.0.0.1",
			"--lifecycle-grpc-port", fmt.Sprintf("%d", ports[0]),
			"--lifecycle-http-port", fmt.Sprintf("%d", ports[1]),
		)
	}

	cmd := lifecycle.NewCommand()
	cmd.SetArgs(args)
	return cmd.Execute()
}

func downloadReplicaManifest(ctx context.Context, cloudFS remote.FS, key string) (*replicaManifestJSON, []byte) {
	rc, err := cloudFS.Download(ctx, key)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	raw, err := readAllAndClose(rc)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	var manifest replicaManifestJSON
	gomega.Expect(json.Unmarshal(raw, &manifest)).To(gomega.Succeed())
	return &manifest, raw
}

func verifyManifestFilesInCloud(ctx context.Context, statFS remote.StatFS, replicaPrefix string, manifest *replicaManifestJSON) {
	gomega.Expect(manifest.Files).NotTo(gomega.BeEmpty())
	for _, f := range manifest.Files {
		info, err := statFS.Stat(ctx, replicaPrefix+f.Path)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "missing cloud object %s%s", replicaPrefix, f.Path)
		gomega.Expect(info.Size).To(gomega.Equal(f.Size))
		gomega.Expect(info.ChecksumCRC32C).To(gomega.Equal(f.ChecksumCRC32C))
	}
}

var _ = ginkgo.Describe("I-2 Per-Replica Cloud Offloading & Exclusive Manifest Commits", func() {
	ginkgo.It("offloads 2 independent replicas with pre-upload compaction, isolated keyspaces, and prune=false skip", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupName   = "i2_replica_metrics"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i2-two-replicas")

		replicaA := startDataCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replicaA.closeFn)
		replicaB := startDataCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replicaB.closeFn)
		gomega.Expect(replicaA.nodeID).NotTo(gomega.Equal(replicaB.nodeID))

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segNameA, srcPartsA := seedExpiredMeasureBatches(ctx, replicaA, groupName, measureName, tenDaysAgo, 3, 4, 0)
		segNameB, srcPartsB := seedExpiredMeasureBatches(ctx, replicaB, groupName, measureName, tenDaysAgo, 2, 3, 100)
		gomega.Expect(segNameA).To(gomega.Equal(segNameB))
		gomega.Expect(srcPartsA).To(gomega.BeNumerically(">=", 3))
		gomega.Expect(srcPartsB).To(gomega.BeNumerically(">=", 2))

		// Offload Replica A and Replica B independently with compaction enabled and prune=false.
		gomega.Expect(runLifecycleOffload(replicaA, suiteHarness.proxy.URL(), false, false)).To(gomega.Succeed())
		gomega.Expect(runLifecycleOffload(replicaB, suiteHarness.proxy.URL(), false, false)).To(gomega.Succeed())

		directFS, err := suiteHarness.newDirectFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		statFS, ok := directFS.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue())

		prefixA := path.Join("measure", groupName, segNameA, "shard-0", "replicas", replicaA.nodeID) + "/"
		prefixB := path.Join("measure", groupName, segNameB, "shard-0", "replicas", replicaB.nodeID) + "/"

		manifestsA, err := directFS.List(ctx, prefixA+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifestsA).To(gomega.HaveLen(1))

		manifestsB, err := directFS.List(ctx, prefixB+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifestsB).To(gomega.HaveLen(1))

		manifestA, _ := downloadReplicaManifest(ctx, directFS, manifestsA[0])
		manifestB, _ := downloadReplicaManifest(ctx, directFS, manifestsB[0])

		// Both replicas stay strictly isolated under replicas/<node_id>/ with schema_revision and compacted 1-part layout.
		gomega.Expect(manifestA.NodeID).To(gomega.Equal(replicaA.nodeID))
		gomega.Expect(manifestB.NodeID).To(gomega.Equal(replicaB.nodeID))
		gomega.Expect(manifestA.SchemaRevision).To(gomega.BeNumerically(">", 0))
		gomega.Expect(manifestB.SchemaRevision).To(gomega.BeNumerically(">", 0))
		gomega.Expect(manifestA.Parts).To(gomega.HaveLen(1), "pre-upload compaction must reduce Replica A from %d parts to 1", srcPartsA)
		gomega.Expect(manifestB.Parts).To(gomega.HaveLen(1), "pre-upload compaction must reduce Replica B from %d parts to 1", srcPartsB)
		gomega.Expect(manifestA.Files).NotTo(gomega.Equal(manifestB.Files), "divergent replicas must preserve distinct compacted payloads")

		verifyManifestFilesInCloud(ctx, statFS, prefixA, manifestA)
		verifyManifestFilesInCloud(ctx, statFS, prefixB, manifestB)

		// Local segments remain on disk when --lifecycle-prune-local-replicas=false.
		segPathA := filepath.Join(replicaA.dataRoot, "measure", "data", groupName, segNameA)
		segPathB := filepath.Join(replicaB.dataRoot, "measure", "data", groupName, segNameB)
		_, statErrA := os.Stat(segPathA)
		_, statErrB := os.Stat(segPathB)
		gomega.Expect(statErrA).NotTo(gomega.HaveOccurred())
		gomega.Expect(statErrB).NotTo(gomega.HaveOccurred())

		// Second pass with prune=false and a fresh progress file skips already-committed segment with 0 new uploads.
		suiteHarness.proxy.Reset()
		gomega.Expect(runLifecycleOffload(replicaA, suiteHarness.proxy.URL(), false, false)).To(gomega.Succeed())
		for _, req := range suiteHarness.proxy.Requests() {
			gomega.Expect(req.Method).NotTo(gomega.Equal(http.MethodPut), "already-committed segment must not upload on second pass")
			gomega.Expect(req.Method).NotTo(gomega.Equal(http.MethodPost), "already-committed segment must not initiate MPU on second pass")
		}

		// Third pass with prune=true deletes the expired local segment on Replica A while Replica B stays untouched.
		gomega.Expect(runLifecycleOffload(replicaA, suiteHarness.proxy.URL(), true, false)).To(gomega.Succeed())
		_, statErrA = os.Stat(segPathA)
		gomega.Expect(os.IsNotExist(statErrA)).To(gomega.BeTrue(), "prune=true must delete committed local segment on Replica A")
		_, statErrB = os.Stat(segPathB)
		gomega.Expect(statErrB).NotTo(gomega.HaveOccurred(), "Replica B must remain untouched")

		ginkgo.GinkgoWriter.Printf("I-2 2-replica offload verified: A(%d->1 parts, node=%s) B(%d->1 parts, node=%s)\n",
			srcPartsA, replicaA.nodeID, srcPartsB, replicaB.nodeID)
	})

	ginkgo.It("handles matching, divergent, and concurrent If-None-Match .snp manifest collisions against live MinIO", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		// Edge Case A: Matching existing .snp (simulated crash right after commit before cleanup) returns 412 ->
		// ErrAlreadyExists at ConditionalUploader while preserving identical bytes, and lifecycle accepts matching .snp.
		basePrefix := nextTestPrefix("i2-if-none-match")
		proxiedFS, err := suiteHarness.newProxiedFS(ctx, basePrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		directFS, err := suiteHarness.newDirectFS(ctx, basePrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		excl := proxiedFS.(remote.ConditionalUploader)

		const matchKey = "measure/g/seg-20260601/shard-0/replicas/node-match/manifests/snap-1.snp"
		matchPayload := []byte(`{"snapshot_id":"snap-1","group":"g","schema_revision":3,"parts":["0000000000000001"],"files":[]}`)
		gomega.Expect(excl.UploadIfNotExists(ctx, matchKey, bytes.NewReader(matchPayload))).To(gomega.Succeed())

		suiteHarness.proxy.Reset()
		dupErr := excl.UploadIfNotExists(ctx, matchKey, bytes.NewReader(matchPayload))
		gomega.Expect(errors.Is(dupErr, remote.ErrAlreadyExists)).To(gomega.BeTrue(), "expected ErrAlreadyExists, got %v", dupErr)
		reqs := suiteHarness.proxy.Requests()
		gomega.Expect(reqs).To(gomega.HaveLen(1))
		gomega.Expect(reqs[0].StatusCode).To(gomega.Equal(http.StatusPreconditionFailed))

		rc, err := directFS.Download(ctx, matchKey)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gotMatch, err := readAllAndClose(rc)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(gotMatch).To(gomega.Equal(matchPayload))

		// Edge Case B: Divergent existing .snp raced onto the exact manifest key right before commit:
		// lifecycle hits 412 -> ErrAlreadyExists, does NOT overwrite existing .snp, and does NOT prune local segment.
		const (
			groupName   = "i2_divergent_metrics"
			measureName = "cpu_usage"
		)
		divergentPrefix := nextTestPrefix("i2-divergent")
		replica := startDataCloudReplica(groupName, measureName, suiteHarness.bucket, divergentPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName, _ := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 2, 3, 200)
		localSegPath := filepath.Join(replica.dataRoot, "measure", "data", groupName, segName)

		divergentDirectFS, err := suiteHarness.newDirectFS(ctx, divergentPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		divergentExcl := divergentDirectFS.(remote.ConditionalUploader)

		preseededManifest := []byte(`{"snapshot_id":"conflict","group":"i2_divergent_metrics","schema_revision":999,"parts":["ffffffffffffffff"],"files":[]}`)
		var (
			seededKeyMu sync.Mutex
			seededKey   string
			rawSeenPath string
			seedErr     error
		)
		trimPrefix := "/" + path.Join(suiteHarness.bucket, divergentPrefix) + "/"
		suiteHarness.proxy.Reset()
		suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
			if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/manifests/") && strings.HasSuffix(r.URL.Path, ".snp") {
				return faultAction{
					beforeForward: func(req *http.Request, _ []byte) {
						relKey := strings.TrimPrefix(req.URL.Path, trimPrefix)
						seededKeyMu.Lock()
						defer seededKeyMu.Unlock()
						if seededKey == "" {
							rawSeenPath = req.URL.Path
							seededKey = relKey
							seedErr = divergentExcl.UploadIfNotExists(ctx, relKey, bytes.NewReader(preseededManifest))
						}
					},
				}
			}
			return faultAction{}
		})

		// Scheduled 1-cycle run logs the divergent-manifest error without calling os.Exit and must retain local files.
		gomega.Expect(runLifecycleOffload(replica, suiteHarness.proxy.URL(), true, true)).To(gomega.Succeed())
		gomega.Expect(seedErr).NotTo(gomega.HaveOccurred())
		gomega.Expect(seededKey).NotTo(gomega.BeEmpty(), "proxy must have intercepted manifest PUT; trimPrefix=%s", trimPrefix)
		gomega.Expect(strings.HasPrefix(rawSeenPath, trimPrefix)).To(gomega.BeTrue(),
			"manifest PUT path %q did not start with expected prefix %q", rawSeenPath, trimPrefix)

		var saw412OnManifest bool
		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodPut && strings.Contains(req.Path, "/manifests/") && strings.HasSuffix(req.Path, ".snp") && req.StatusCode == http.StatusPreconditionFailed {
				saw412OnManifest = true
			}
		}
		gomega.Expect(saw412OnManifest).To(gomega.BeTrue(), "lifecycle manifest commit must hit HTTP 412 PreconditionFailed (seededKey=%q, rawSeenPath=%q)", seededKey, rawSeenPath)

		// Existing divergent .snp in MinIO must remain untouched.
		rc, err = divergentDirectFS.Download(ctx, seededKey)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gotConflicting, err := readAllAndClose(rc)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(gotConflicting).To(gomega.Equal(preseededManifest))

		// Local segment must NOT be pruned even though --lifecycle-prune-local-replicas=true.
		_, localStatErr := os.Stat(localSegPath)
		gomega.Expect(localStatErr).NotTo(gomega.HaveOccurred(), "divergent manifest collision must block local segment pruning")

		// Edge Case C: Concurrent 2-goroutine race calling UploadIfNotExists on the exact same .snp key against live MinIO.
		suiteHarness.proxy.Reset()
		const raceKey = "measure/g/seg-20260601/shard-0/replicas/node-race/manifests/snap-race.snp"
		payload1 := []byte(`{"snapshot_id":"snap-race","winner":"goroutine-1","schema_revision":1}`)
		payload2 := []byte(`{"snapshot_id":"snap-race","winner":"goroutine-2","schema_revision":2}`)

		startBarrier := make(chan struct{})
		results := make([]error, 2)
		var wg sync.WaitGroup
		wg.Add(2)
		for i, payload := range [][]byte{payload1, payload2} {
			idx := i
			data := payload
			go func() {
				defer wg.Done()
				<-startBarrier
				results[idx] = excl.UploadIfNotExists(ctx, raceKey, bytes.NewReader(data))
			}()
		}
		close(startBarrier)
		wg.Wait()

		var (
			succeeded     int
			alreadyExists int
			winnerPayload []byte
		)
		for i, res := range results {
			switch {
			case res == nil:
				succeeded++
				if i == 0 {
					winnerPayload = payload1
				} else {
					winnerPayload = payload2
				}
			case errors.Is(res, remote.ErrAlreadyExists):
				alreadyExists++
			default:
				ginkgo.Fail(fmt.Sprintf("unexpected error from concurrent UploadIfNotExists[%d]: %v", i, res))
			}
		}
		gomega.Expect(succeeded).To(gomega.Equal(1), "exactly one concurrent writer must win")
		gomega.Expect(alreadyExists).To(gomega.Equal(1), "exactly one concurrent writer must fail with ErrAlreadyExists")

		rc, err = directFS.Download(ctx, raceKey)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gotWinner, err := readAllAndClose(rc)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(gotWinner).To(gomega.Equal(winnerPayload))
	})
})
