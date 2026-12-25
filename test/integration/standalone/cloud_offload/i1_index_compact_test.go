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
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	measurev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/measure/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	"github.com/apache/skywalking-banyandb/banyand/backup/lifecycle"
	"github.com/apache/skywalking-banyandb/banyand/backup/snapshot"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/banyand/measure"
	"github.com/apache/skywalking-banyandb/banyand/metadata/service"
	"github.com/apache/skywalking-banyandb/pkg/fs"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
)

type diskPartMetadata struct {
	TotalCount uint64 `json:"totalCount"`
}

func readDiskPartTotalCount(partDir string) (uint64, error) {
	raw, err := os.ReadFile(filepath.Join(partDir, "metadata.json"))
	if err != nil {
		return 0, err
	}
	var pm diskPartMetadata
	if unmarshalErr := json.Unmarshal(raw, &pm); unmarshalErr != nil {
		return 0, unmarshalErr
	}
	return pm.TotalCount, nil
}

func findSealedPartDirs(root string) ([]string, error) {
	var parts []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || d.Name() != "metadata.json" {
			return nil
		}
		parent := filepath.Dir(p)
		if _, parseErr := strconv.ParseUint(filepath.Base(parent), 16, 64); parseErr != nil {
			return nil
		}
		parts = append(parts, parent)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(parts)
	return parts, nil
}

func writeMeasureBatch(
	ctx context.Context,
	client measurev1.MeasureServiceClient,
	groupName string,
	measureName string,
	baseTime time.Time,
	startIdx int,
	count int,
) error {
	stream, err := client.Write(ctx)
	if err != nil {
		return err
	}
	for i := 0; i < count; i++ {
		idx := startIdx + i
		req := &measurev1.WriteRequest{
			Metadata: &commonv1.Metadata{
				Group: groupName,
				Name:  measureName,
			},
			DataPoint: &measurev1.DataPointValue{
				Timestamp: timestamppb.New(baseTime.Add(time.Duration(idx) * time.Second)),
				TagFamilies: []*modelv1.TagFamilyForWrite{{
					Tags: []*modelv1.TagValue{{
						Value: &modelv1.TagValue_Str{Str: &modelv1.Str{Value: fmt.Sprintf("svc-%d", idx%2)}},
					}},
				}},
				Fields: []*modelv1.FieldValue{{
					Value: &modelv1.FieldValue_Int{Int: &modelv1.Int{Value: int64(idx * 10)}},
				}},
			},
			MessageId: uint64(idx + 1),
		}
		if sendErr := stream.Send(req); sendErr != nil {
			return sendErr
		}
		resp, recvErr := stream.Recv()
		if recvErr != nil {
			return recvErr
		}
		if resp.GetStatus() != modelv1.Status_STATUS_SUCCEED.String() {
			return fmt.Errorf("measure write rejected: status=%s", resp.GetStatus())
		}
	}
	return stream.CloseSend()
}

var _ = ginkgo.Describe("I-1 Cloud Groups Index, Flags & Pre-Upload Compaction", func() {
	ginkgo.It("builds cloud_groups_index.json via live IndexService and recovers via LoadOrRebuildIndex", func() {
		ctx := context.Background()

		metaSvc, err := service.NewService()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		indexSvc := cloud.NewIndexService(metaSvc, nil)

		metaPath, metaCleanup, err := test.NewSpace()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(metaCleanup)

		ports, err := test.AllocateFreePorts(1)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		indexDir, err := os.MkdirTemp("", "banyandb-i1-index-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(indexDir) })

		indexPath := filepath.Join(indexDir, cloud.DefaultCloudGroupsIndexFile)
		stopModules := test.SetupModules(
			[]string{
				"--schema-server-root-path=" + metaPath,
				fmt.Sprintf("--schema-server-grpc-port=%d", ports[0]),
				"--schema-server-grpc-host=127.0.0.1",
				"--cloud-groups-index-path=" + indexPath,
			},
			metaSvc,
			indexSvc,
		)
		ginkgo.DeferCleanup(stopModules)

		interval := &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1}
		ttl := &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7}

		_, err = metaSvc.GroupRegistry().CreateGroup(ctx, &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "i1-local-only"},
			Catalog:  commonv1.Catalog_CATALOG_STREAM,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: interval,
				Ttl:             ttl,
			},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		_, err = metaSvc.GroupRegistry().CreateGroup(ctx, &commonv1.Group{
			Metadata: &commonv1.Metadata{Name: "i1-cloud-metrics"},
			Catalog:  commonv1.Catalog_CATALOG_MEASURE,
			ResourceOpts: &commonv1.ResourceOpts{
				ShardNum:        1,
				SegmentInterval: interval,
				Ttl:             ttl,
				Stages: []*commonv1.LifecycleStage{{
					Name:            "cold",
					ShardNum:        1,
					SegmentInterval: interval,
					Ttl:             ttl,
					Close:           true,
					CloudStorage: &commonv1.CloudStorage{
						Provider: "s3",
						Target:   suiteHarness.bucket,
						Prefix:   "prod",
					},
				}},
			},
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		wantEntries := []cloud.GroupEntry{{
			Name:       "i1-cloud-metrics",
			Catalog:    commonv1.Catalog_CATALOG_MEASURE.String(),
			CloudStage: "cold",
			Provider:   "s3",
			Target:     suiteHarness.bucket,
			Prefix:     "prod",
		}}

		gomega.Eventually(func(g gomega.Gomega) {
			idx, readErr := cloud.ReadIndex(indexPath)
			g.Expect(readErr).NotTo(gomega.HaveOccurred())
			g.Expect(idx.Groups).To(gomega.Equal(wantEntries))
		}, 5*time.Second, 20*time.Millisecond).Should(gomega.Succeed())

		// Healthy index loads directly without fallback rebuild.
		loaded, rebuilt, err := cloud.LoadOrRebuildIndex(ctx, indexPath, metaSvc.GroupRegistry())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(rebuilt).To(gomega.BeFalse())
		gomega.Expect(loaded.Groups).To(gomega.Equal(wantEntries))

		// Deleted index is rebuilt atomically from metadata registry.
		gomega.Expect(os.Remove(indexPath)).To(gomega.Succeed())
		recovered, rebuilt, err := cloud.LoadOrRebuildIndex(ctx, indexPath, metaSvc.GroupRegistry())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(rebuilt).To(gomega.BeTrue())
		gomega.Expect(recovered.Groups).To(gomega.Equal(wantEntries))

		// Subsequent load reads the freshly rebuilt file directly.
		reloaded, rebuilt, err := cloud.LoadOrRebuildIndex(ctx, indexPath, metaSvc.GroupRegistry())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(rebuilt).To(gomega.BeFalse())
		gomega.Expect(reloaded.Groups).To(gomega.Equal(wantEntries))

		// Corrupted index JSON triggers fallback rebuild and restores valid on-disk JSON.
		gomega.Expect(os.WriteFile(indexPath, []byte("{corrupted-json"), 0o600)).To(gomega.Succeed())
		repaired, rebuilt, err := cloud.LoadOrRebuildIndex(ctx, indexPath, metaSvc.GroupRegistry())
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(rebuilt).To(gomega.BeTrue())
		gomega.Expect(repaired.Groups).To(gomega.Equal(wantEntries))

		diskIdx, err := cloud.ReadIndex(indexPath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(diskIdx.Groups).To(gomega.Equal(wantEntries))
	})

	ginkgo.It("parses cloud offload Cobra flags on lifecycle.NewCommand", func() {
		cmd := lifecycle.NewCommand()

		defaultIndex, err := cmd.Flags().GetString("cloud-groups-index-path")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(defaultIndex).To(gomega.BeEmpty())

		defaultCompact, err := cmd.Flags().GetBool("lifecycle-pre-upload-compact")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(defaultCompact).To(gomega.BeTrue())

		defaultScratch, err := cmd.Flags().GetString("lifecycle-scratch-dir")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(defaultScratch).To(gomega.BeEmpty())

		tmpDir, err := os.MkdirTemp("", "banyandb-i1-flags-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(tmpDir) })

		indexPath := filepath.Join(tmpDir, cloud.DefaultCloudGroupsIndexFile)
		scratchDir := filepath.Join(tmpDir, "scratch")

		err = cmd.ParseFlags([]string{
			"--cloud-groups-index-path=" + indexPath,
			"--lifecycle-pre-upload-compact=false",
			"--lifecycle-scratch-dir=" + scratchDir,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		gotIndex, err := cmd.Flags().GetString("cloud-groups-index-path")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(gotIndex).To(gomega.Equal(indexPath))

		gotCompact, err := cmd.Flags().GetBool("lifecycle-pre-upload-compact")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(gotCompact).To(gomega.BeFalse())

		gotScratch, err := cmd.Flags().GetString("lifecycle-scratch-dir")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(gotScratch).To(gomega.Equal(scratchDir))
	})

	ginkgo.It("compacts multiple sealed measure parts in scratch dir and uploads consolidated part to MinIO", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		dataRoot, spaceCleanup, err := test.NewSpace()
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(spaceCleanup)

		ports, err := test.AllocateFreePorts(5)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		addr, _, closeServer := setup.EmptyClosableStandalone(
			nil,
			dataRoot,
			ports,
			"--measure-flush-timeout=200ms",
			"--measure-min-merge-multiplier=100",
		)
		ginkgo.DeferCleanup(closeServer)

		conn, err := grpchelper.Conn(addr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = conn.Close() })

		const (
			groupName   = "i1_compact_metrics"
			measureName = "cpu_usage"
		)

		gClient := databasev1.NewGroupRegistryServiceClient(conn)
		_, err = gClient.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: groupName},
				Catalog:  commonv1.Catalog_CATALOG_MEASURE,
				ResourceOpts: &commonv1.ResourceOpts{
					ShardNum:        1,
					SegmentInterval: &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1},
					Ttl:             &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 7},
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

		mWriteClient := measurev1.NewMeasureServiceClient(conn)
		baseTime := time.Now().UTC().Truncate(time.Minute)

		// Write 3 separate batches, waiting for each flush so the shard holds >= 3 distinct sealed parts.
		const rowsPerBatch = 4
		dataDir := filepath.Join(dataRoot, "measure", "data", groupName)
		for batch := 0; batch < 3; batch++ {
			batchIdx := batch
			gomega.Eventually(func(g gomega.Gomega) {
				writeErr := writeMeasureBatch(ctx, mWriteClient, groupName, measureName, baseTime, batchIdx*rowsPerBatch, rowsPerBatch)
				g.Expect(writeErr).NotTo(gomega.HaveOccurred())
			}, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())

			wantParts := batch + 1
			wantRows := uint64((batch + 1) * rowsPerBatch)
			gomega.Eventually(func(g gomega.Gomega) {
				parts, findErr := findSealedPartDirs(dataDir)
				g.Expect(findErr).NotTo(gomega.HaveOccurred())
				g.Expect(len(parts)).To(gomega.BeNumerically(">=", wantParts))
				var flushedRows uint64
				for _, partDir := range parts {
					rows, countErr := readDiskPartTotalCount(partDir)
					g.Expect(countErr).NotTo(gomega.HaveOccurred())
					flushedRows += rows
				}
				g.Expect(flushedRows).To(gomega.Equal(wantRows))
			}, 10*time.Second, 100*time.Millisecond).Should(gomega.Succeed())
		}

		// Snapshot the sealed parts so compaction reads immutable hard-linked files.
		snaps, err := snapshot.Get(ctx, addr, false, false, "", &databasev1.SnapshotRequest_Group{
			Group:   groupName,
			Catalog: commonv1.Catalog_CATALOG_MEASURE,
		})
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var measureSnapDir string
		for _, snp := range snaps {
			if snp.GetCatalog() != commonv1.Catalog_CATALOG_MEASURE {
				continue
			}
			measureSnapDir, err = snapshot.Dir(snp, "", dataRoot, "", "", "")
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			break
		}
		gomega.Expect(measureSnapDir).NotTo(gomega.BeEmpty())

		srcParts, err := findSealedPartDirs(filepath.Join(measureSnapDir, groupName))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(len(srcParts)).To(gomega.BeNumerically(">=", 2))

		var expectedTotalRows uint64
		for _, partDir := range srcParts {
			rows, countErr := readDiskPartTotalCount(partDir)
			gomega.Expect(countErr).NotTo(gomega.HaveOccurred())
			expectedTotalRows += rows
		}
		gomega.Expect(expectedTotalRows).To(gomega.Equal(uint64(3 * rowsPerBatch)))

		// Compact multiple sealed parts into 1 consolidated part in a dedicated scratch directory.
		scratchDir, err := os.MkdirTemp("", "banyandb-i1-compact-scratch-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(scratchDir) })

		const compactedPartID uint64 = 0x100
		compactedPath, err := measure.CompactParts(ctx, fs.NewLocalFileSystem(), srcParts, scratchDir, compactedPartID)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		compactedParts, err := findSealedPartDirs(scratchDir)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(compactedParts).To(gomega.Equal([]string{compactedPath}))
		gomega.Expect(len(compactedParts)).To(gomega.BeNumerically("<", len(srcParts)))

		mergedRows, err := readDiskPartTotalCount(compactedPath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(mergedRows).To(gomega.Equal(expectedTotalRows))

		// Upload every file of the consolidated part to live MinIO and verify size + CRC32C via StatFS.
		cloudFS, err := suiteHarness.newProxiedFS(ctx, nextTestPrefix("i1-compact"))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		statFS, ok := cloudFS.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue())

		entries, err := os.ReadDir(compactedPath)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(entries).NotTo(gomega.BeEmpty())

		partPrefix := path.Join("measure", groupName, "shard-0", filepath.Base(compactedPath))
		uploadedCount := 0
		for _, entry := range entries {
			if entry.IsDir() {
				continue
			}
			raw, readErr := os.ReadFile(filepath.Join(compactedPath, entry.Name()))
			gomega.Expect(readErr).NotTo(gomega.HaveOccurred())

			objectKey := path.Join(partPrefix, entry.Name())
			gomega.Expect(cloudFS.Upload(ctx, objectKey, bytes.NewReader(raw))).To(gomega.Succeed())

			info, statErr := statFS.Stat(ctx, objectKey)
			gomega.Expect(statErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(info.Size).To(gomega.Equal(int64(len(raw))))
			gomega.Expect(info.ChecksumCRC32C).To(gomega.Equal(crc32cBase64(raw)))
			uploadedCount++
		}
		gomega.Expect(uploadedCount).To(gomega.BeNumerically(">=", 2))
		ginkgo.GinkgoWriter.Printf("I-1 compacted %d sealed parts (%d rows) -> 1 part (%d files uploaded & CRC32C-verified in MinIO)\n",
			len(srcParts), mergedRows, uploadedCount)
	})
})
