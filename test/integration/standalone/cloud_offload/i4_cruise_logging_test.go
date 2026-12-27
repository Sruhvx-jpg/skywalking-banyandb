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
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/common/v1"
	databasev1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/database/v1"
	modelv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/model/v1"
	streamv1 "github.com/apache/skywalking-banyandb/api/proto/banyandb/stream/v1"
	"github.com/apache/skywalking-banyandb/banyand/backup/lifecycle"
	"github.com/apache/skywalking-banyandb/banyand/cloud"
	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
	"github.com/apache/skywalking-banyandb/pkg/grpchelper"
	"github.com/apache/skywalking-banyandb/pkg/logger"
	"github.com/apache/skywalking-banyandb/pkg/test"
	"github.com/apache/skywalking-banyandb/pkg/test/setup"
)

type nativeLogRow struct {
	tags   map[string]string
	fields map[string]any
}

func startNativeLogCloudReplica(groupName, measureName, bucket, cloudPrefix string) *dataReplicaNode {
	metaDir, err := os.MkdirTemp("", "banyandb-i4-cruise-meta-")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	dfWriter := setup.NewDiscoveryFileWriter(metaDir)
	clusterCfg := setup.PropertyClusterConfig(dfWriter)

	indexPath := filepath.Join(metaDir, cloud.DefaultCloudGroupsIndexFile)
	scratchDir := filepath.Join(metaDir, "scratch")

	dataAddr, dataRoot, _, closeData := setup.DataNodeWithAddrAndDir(
		clusterCfg,
		setup.ReceiverFlag,
		setup.FastSchemaSync,
		"--measure-flush-timeout=0s",
		"--measure-max-fan-out-size=1B",
		"--cloud-groups-index-path="+indexPath,
	)

	liaisonAddr, closeLiaison := setup.LiaisonNode(clusterCfg, setup.FastSchemaSync)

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

	// Wait for the receiver data node to materialize _monitoring_log before running lifecycle.
	gomega.Eventually(func() error {
		_, queryErr := queryMonitoringLogs(conn)
		return queryErr
	}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())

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
	}, 10*time.Second, 50*time.Millisecond).Should(gomega.Succeed())

	return node
}

func runLifecycleOffloadWithNativeLogging(
	node *dataReplicaNode,
	s3Endpoint string,
	pruneLocal bool,
	scheduledOneShot bool,
) error {
	runDir, err := os.MkdirTemp("", "banyandb-i4-lifecycle-run-")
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
		"--logging-level=info",
		"--logging-native-enabled=true",
		"--logging-native-level=info",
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

func queryMonitoringLogs(conn *grpc.ClientConn) ([]nativeLogRow, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	now := time.Now().Truncate(time.Millisecond)
	resp, err := streamv1.NewStreamServiceClient(conn).Query(ctx, &streamv1.QueryRequest{
		Groups:    []string{logger.NativeLogGroup},
		Name:      "log",
		TimeRange: &modelv1.TimeRange{Begin: timestamppb.New(now.Add(-time.Hour)), End: timestamppb.New(now.Add(time.Hour))},
		Limit:     900,
		Projection: &modelv1.TagProjection{TagFamilies: []*modelv1.TagProjection_TagFamily{
			{Name: "searchable", Tags: []string{"node_id", "node_type", "module", "level", "message"}},
			{Name: "data", Tags: []string{"fields"}},
		}},
	})
	if err != nil {
		return nil, err
	}
	rows := make([]nativeLogRow, 0, len(resp.GetElements()))
	for _, elem := range resp.GetElements() {
		r := nativeLogRow{tags: make(map[string]string), fields: make(map[string]any)}
		for _, family := range elem.GetTagFamilies() {
			for _, tag := range family.GetTags() {
				if s := tag.GetValue().GetStr(); s != nil {
					r.tags[tag.GetKey()] = s.GetValue()
				}
				if b := tag.GetValue().GetBinaryData(); len(b) > 0 {
					_ = json.Unmarshal(b, &r.fields)
				}
			}
		}
		rows = append(rows, r)
	}
	return rows, nil
}

func filterLogRows(rows []nativeLogRow, module string) []nativeLogRow {
	var out []nativeLogRow
	for _, r := range rows {
		if r.tags["module"] == module {
			out = append(out, r)
		}
	}
	return out
}

var _ = ginkgo.Describe("I-4 Cruise Operational Self-Logging (_monitoring_log)", func() {
	ginkgo.AfterEach(func() {
		_ = logger.Init(logger.Logging{Env: "prod", Level: "info"})
	})

	ginkgo.It("stores one LIFECYCLE.CLOUD-OFFLOAD summary, CLOUD.INDEX rebuild, and zero REMOTE.S3 noise on healthy offload", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupName   = "i4_cruise_ok"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i4-cruise-ok")

		replica := startNativeLogCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName, srcParts := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 3, 4, 0)
		gomega.Expect(srcParts).To(gomega.BeNumerically(">=", 3))

		// Remove local index so lifecycle triggers the CLOUD.INDEX fallback rebuild path too.
		gomega.Expect(os.Remove(replica.indexPath)).To(gomega.Succeed())

		gomega.Expect(runLifecycleOffloadWithNativeLogging(replica, suiteHarness.proxy.URL(), true, false)).To(gomega.Succeed())

		conn, err := grpchelper.Conn(replica.liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { _ = conn.Close() }()

		gomega.Eventually(func(g gomega.Gomega) {
			rows, queryErr := queryMonitoringLogs(conn)
			g.Expect(queryErr).NotTo(gomega.HaveOccurred())

			offloadRows := filterLogRows(rows, "LIFECYCLE.CLOUD-OFFLOAD")
			g.Expect(offloadRows).To(gomega.HaveLen(1), "cruise mode must emit exactly 1 Info summary per offloaded segment, not per-file lines")

			summary := offloadRows[0]
			g.Expect(summary.tags["level"]).To(gomega.Equal("info"))
			g.Expect(summary.tags["node_type"]).To(gomega.Equal("lifecycle"))
			g.Expect(summary.tags["message"]).To(gomega.Equal("cloud segment offloaded"))
			g.Expect(summary.fields["op_id"]).NotTo(gomega.BeEmpty())
			g.Expect(summary.fields["group"]).To(gomega.Equal(groupName))
			g.Expect(summary.fields["catalog"]).To(gomega.Equal("measure"))
			g.Expect(summary.fields["segment"]).To(gomega.Equal(segName))
			g.Expect(summary.fields["shards"]).To(gomega.Equal(float64(1)))
			g.Expect(summary.fields["parts_in"]).To(gomega.BeNumerically(">=", 3))
			g.Expect(summary.fields["parts_out"]).To(gomega.Equal(float64(1)))
			g.Expect(summary.fields["files"]).To(gomega.BeNumerically(">", 0))
			g.Expect(summary.fields["bytes"]).To(gomega.BeNumerically(">", 0))
			g.Expect(summary.fields).To(gomega.HaveKey("duration"))
			g.Expect(summary.fields["pruned"]).To(gomega.BeTrue())

			indexRows := filterLogRows(rows, "CLOUD.INDEX")
			g.Expect(indexRows).To(gomega.HaveLen(1))
			g.Expect(indexRows[0].tags["level"]).To(gomega.Equal("info"))
			g.Expect(indexRows[0].fields["op_id"]).NotTo(gomega.BeEmpty())
			g.Expect(indexRows[0].fields).To(gomega.HaveKey("duration"))

			s3Rows := filterLogRows(rows, "REMOTE.S3")
			g.Expect(s3Rows).To(gomega.BeEmpty(), "remote.s3 must remain silent on healthy requests")
		}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())
	})

	ginkgo.It("stores REMOTE.S3 507 quota Error and LIFECYCLE.CLOUD-OFFLOAD failure Error in _monitoring_log", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupName   = "i4_cruise_quota"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i4-cruise-quota")

		replica := startNativeLogCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName, _ := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 2, 3, 50)

		suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
			if r.Method == http.MethodPut && strings.Contains(r.URL.Path, cloudPrefix) {
				return faultAction{
					shortCircuitStatus: http.StatusInsufficientStorage,
					shortCircuitBody: `<?xml version="1.0" encoding="UTF-8"?>` +
						`<Error><Code>XMinioStorageFull</Code><Message>Storage backend has reached its minimum free drive threshold.</Message></Error>`,
				}
			}
			return faultAction{}
		})

		// Scheduled 1-shot run handles the error without os.Exit and drains native logs on graceful stop.
		gomega.Expect(runLifecycleOffloadWithNativeLogging(replica, suiteHarness.proxy.URL(), true, true)).To(gomega.Succeed())

		conn, err := grpchelper.Conn(replica.liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { _ = conn.Close() }()

		gomega.Eventually(func(g gomega.Gomega) {
			rows, queryErr := queryMonitoringLogs(conn)
			g.Expect(queryErr).NotTo(gomega.HaveOccurred())

			s3Rows := filterLogRows(rows, "REMOTE.S3")
			g.Expect(s3Rows).NotTo(gomega.BeEmpty())
			g.Expect(s3Rows[0].tags["level"]).To(gomega.Equal("error"))
			g.Expect(s3Rows[0].fields["target"]).To(gomega.Equal(suiteHarness.bucket))
			g.Expect(s3Rows[0].fields["operation"]).To(gomega.Equal("Upload"))
			g.Expect(s3Rows[0].fields["status_code"]).To(gomega.Equal(float64(http.StatusInsufficientStorage)))
			g.Expect(s3Rows[0].fields).To(gomega.HaveKey("error"))

			offloadRows := filterLogRows(rows, "LIFECYCLE.CLOUD-OFFLOAD")
			var sawQuotaAlert, sawSegmentErr bool
			for _, r := range offloadRows {
				if r.tags["level"] != "error" {
					continue
				}
				if r.fields["group"] != groupName || r.fields["segment"] != segName {
					continue
				}
				g.Expect(r.fields["op_id"]).NotTo(gomega.BeEmpty())
				if strings.Contains(r.tags["message"], "quota exceeded") {
					sawQuotaAlert = true
				}
				if r.tags["message"] == "cloud segment offload failed" {
					sawSegmentErr = true
				}
			}
			g.Expect(sawQuotaAlert).To(gomega.BeTrue(), "expected LIFECYCLE.CLOUD-OFFLOAD quota circuit-breaker error in _monitoring_log")
			g.Expect(sawSegmentErr).To(gomega.BeTrue(), "expected LIFECYCLE.CLOUD-OFFLOAD segment failure error in _monitoring_log")
		}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())
	})

	ginkgo.It("verifies VerifyOnSave via DataNode ProbeService against live MinIO and records CLOUD.PROBE in _monitoring_log", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		metaDir, err := os.MkdirTemp("", "banyandb-i4-probe-meta-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		dfWriter := setup.NewDiscoveryFileWriter(metaDir)
		clusterCfg := setup.PropertyClusterConfig(dfWriter)
		indexPath := filepath.Join(metaDir, cloud.DefaultCloudGroupsIndexFile)

		// Liaison requires a schema server first, and the process-global native log sink is
		// owned by the last role that initializes logging, so the probe DataNode starts last.
		_, _, _, closeSchemaData := setup.DataNodeWithAddrAndDir(
			clusterCfg,
			setup.FastSchemaSync,
			"--s3-endpoint="+suiteHarness.proxy.URL(),
			"--s3-use-path-style=true",
		)
		liaisonAddr, closeLiaison := setup.LiaisonNode(clusterCfg, setup.FastSchemaSync)
		_, _, _, closeProbeData := setup.DataNodeWithAddrAndDir(
			clusterCfg,
			setup.ReceiverFlag,
			setup.FastSchemaSync,
			"--logging-native-enabled=true",
			"--logging-native-level=info",
			"--s3-endpoint="+suiteHarness.proxy.URL(),
			"--s3-use-path-style=true",
			"--cloud-groups-index-path="+indexPath,
		)
		ginkgo.DeferCleanup(func() {
			closeLiaison()
			closeProbeData()
			closeSchemaData()
			_ = os.RemoveAll(metaDir)
		})

		conn, err := grpchelper.Conn(liaisonAddr, 10*time.Second, grpc.WithTransportCredentials(insecure.NewCredentials()))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		defer func() { _ = conn.Close() }()

		gomega.Eventually(func() error {
			_, queryErr := queryMonitoringLogs(conn)
			return queryErr
		}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())

		dayInterval := &commonv1.IntervalRule{Unit: commonv1.IntervalRule_UNIT_DAY, Num: 1}
		gClient := databasev1.NewGroupRegistryServiceClient(conn)

		// Negative probe check: nonexistent bucket must reject creation and emit CLOUD.PROBE error.
		const (
			badGroup  = "i4_probe_bad_bucket"
			badTarget = "nonexistent-sub1-probe-bucket"
		)
		_, err = gClient.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: badGroup},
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
							Provider:     "s3",
							Target:       badTarget,
							Prefix:       nextTestPrefix("i4-sub1-probe-bad"),
							VerifyOnSave: true,
						},
					}},
				},
			},
		})
		gomega.Expect(err).To(gomega.HaveOccurred())
		gomega.Expect(status.Code(err)).To(gomega.Equal(codes.FailedPrecondition))

		_, getErr := gClient.Get(ctx, &databasev1.GroupRegistryServiceGetRequest{Group: badGroup})
		gomega.Expect(getErr).To(gomega.HaveOccurred())
		gomega.Expect(status.Code(getErr)).To(gomega.Equal(codes.NotFound))

		gomega.Eventually(func(g gomega.Gomega) {
			rows, queryErr := queryMonitoringLogs(conn)
			g.Expect(queryErr).NotTo(gomega.HaveOccurred())

			var matched *nativeLogRow
			for _, r := range filterLogRows(rows, "CLOUD.PROBE") {
				if r.tags["level"] == "error" && r.fields["target"] == badTarget {
					rowCopy := r
					matched = &rowCopy
					break
				}
			}
			g.Expect(matched).NotTo(gomega.BeNil(), "expected CLOUD.PROBE error record in _monitoring_log")
			g.Expect(matched.fields["op_id"]).NotTo(gomega.BeEmpty())
			g.Expect(matched.fields["provider"]).To(gomega.Equal("s3"))
			g.Expect(matched.fields["target"]).To(gomega.Equal(badTarget))
			g.Expect(matched.fields).To(gomega.HaveKey("duration"))
			g.Expect(matched.fields["error"]).NotTo(gomega.BeEmpty())
		}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())

		// Positive probe check: live MinIO canary PUT+GET+DELETE, cloud_groups_index.json sync, and CLOUD.PROBE info.
		suiteHarness.proxy.Reset()
		const goodGroup = "i4_probe_ok"
		goodPrefix := nextTestPrefix("i4-sub1-probe")

		_, err = gClient.Create(ctx, &databasev1.GroupRegistryServiceCreateRequest{
			Group: &commonv1.Group{
				Metadata: &commonv1.Metadata{Name: goodGroup},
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
							Provider:     "s3",
							Target:       suiteHarness.bucket,
							Prefix:       goodPrefix,
							VerifyOnSave: true,
						},
					}},
				},
			},
		})
		gomega.Expect(err).To(gomega.Succeed())

		var sawPut, sawGet, sawDelete bool
		for _, req := range suiteHarness.proxy.Requests() {
			if !strings.Contains(req.Path, goodPrefix) || !strings.Contains(req.Path, remote.ProbeObjectPrefix) {
				continue
			}
			gomega.Expect(req.StatusCode).To(gomega.BeNumerically("<", http.StatusBadRequest))
			switch req.Method {
			case http.MethodPut:
				sawPut = true
			case http.MethodGet:
				sawGet = true
			case http.MethodDelete:
				sawDelete = true
			}
		}
		gomega.Expect(sawPut).To(gomega.BeTrue(), "expected PUT canary request against live MinIO")
		gomega.Expect(sawGet).To(gomega.BeTrue(), "expected GET canary request against live MinIO")
		gomega.Expect(sawDelete).To(gomega.BeTrue(), "expected DELETE canary request against live MinIO")

		gomega.Eventually(func(g gomega.Gomega) {
			idx, readErr := cloud.ReadIndex(indexPath)
			g.Expect(readErr).NotTo(gomega.HaveOccurred())
			var found *cloud.GroupEntry
			for i := range idx.Groups {
				if idx.Groups[i].Name == goodGroup {
					found = &idx.Groups[i]
					break
				}
			}
			g.Expect(found).NotTo(gomega.BeNil())
			g.Expect(found.Provider).To(gomega.Equal("s3"))
			g.Expect(found.Target).To(gomega.Equal(suiteHarness.bucket))
			g.Expect(found.Prefix).To(gomega.Equal(goodPrefix))
		}, 10*time.Second, 50*time.Millisecond).Should(gomega.Succeed())

		gomega.Eventually(func(g gomega.Gomega) {
			rows, queryErr := queryMonitoringLogs(conn)
			g.Expect(queryErr).NotTo(gomega.HaveOccurred())

			var matched *nativeLogRow
			for _, r := range filterLogRows(rows, "CLOUD.PROBE") {
				if r.tags["level"] == "info" && r.fields["target"] == suiteHarness.bucket {
					rowCopy := r
					matched = &rowCopy
					break
				}
			}
			g.Expect(matched).NotTo(gomega.BeNil(), "expected CLOUD.PROBE info record in _monitoring_log")
			g.Expect(matched.fields["op_id"]).NotTo(gomega.BeEmpty())
			g.Expect(matched.fields["provider"]).To(gomega.Equal("s3"))
			g.Expect(matched.fields["target"]).To(gomega.Equal(suiteHarness.bucket))
			g.Expect(matched.fields).To(gomega.HaveKey("duration"))
		}, 20*time.Second, 250*time.Millisecond).Should(gomega.Succeed())
	})
})
