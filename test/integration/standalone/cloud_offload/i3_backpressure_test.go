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
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"github.com/shirou/gopsutil/v3/disk"

	"github.com/apache/skywalking-banyandb/banyand/backup/lifecycle"
	"github.com/apache/skywalking-banyandb/banyand/observability"
	"github.com/apache/skywalking-banyandb/pkg/test"
)

const s3SlowDownXML = `<?xml version="1.0" encoding="UTF-8"?>` +
	`<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>`

func runLifecycleOffloadWithRegistry(
	node *dataReplicaNode,
	s3Endpoint string,
	pruneLocal bool,
	scheduledCycles int,
) (observability.MetricsRegistry, error) {
	runDir, err := os.MkdirTemp("", "banyandb-i3-lifecycle-run-")
	if err != nil {
		return nil, err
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

	if scheduledCycles > 0 {
		ports, portErr := test.AllocateFreePorts(2)
		if portErr != nil {
			return nil, portErr
		}
		args = append(args,
			"--schedule", "@every 1s",
			"--max-execution-times", strconv.Itoa(scheduledCycles),
			"--lifecycle-grpc-host", "127.0.0.1",
			"--lifecycle-grpc-port", fmt.Sprintf("%d", ports[0]),
			"--lifecycle-http-port", fmt.Sprintf("%d", ports[1]),
		)
	}

	cmd, reg := lifecycle.NewCommandWithRegistry()
	cmd.SetArgs(args)
	return reg, cmd.Execute()
}

func scrapePrometheusMetrics(reg observability.MetricsRegistry) string {
	provider, ok := reg.(observability.PrometheusHandlerProvider)
	gomega.Expect(ok).To(gomega.BeTrue(), "lifecycle metrics registry must expose a Prometheus handler")
	rec := httptest.NewRecorder()
	provider.PrometheusHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	gomega.Expect(rec.Code).To(gomega.Equal(http.StatusOK))
	return rec.Body.String()
}

func findMetricValue(metricsText, metricPrefix string, requiredLabels ...string) (float64, bool) {
	for _, line := range strings.Split(metricsText, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") || !strings.HasPrefix(line, metricPrefix) {
			continue
		}
		matched := true
		for _, lbl := range requiredLabels {
			if !strings.Contains(line, lbl) {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			continue
		}
		return val, true
	}
	return 0, false
}

var _ = ginkgo.Describe("I-3 Backpressure, Quota Circuit Breaker & Observability", func() {
	ginkgo.It("enforces 507 zero-retry cooldown circuit breaker, exports backlog gauges, and recovers from 503 SlowDown", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		const (
			groupName   = "i3_backpressure_metrics"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i3-backpressure")

		replica := startDataCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName, srcParts := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 2, 3, 300)
		gomega.Expect(srcParts).To(gomega.BeNumerically(">=", 2))

		localSegPath := filepath.Join(replica.dataRoot, "measure", "data", groupName, segName)
		directFS, err := suiteHarness.newDirectFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		manifestPrefix := path.Join("measure", groupName, segName, "shard-0", "replicas", replica.nodeID, "manifests") + "/"

		// Phase 1: Inject 507 Insufficient Storage (XMinioStorageFull) on PUT across 2 scheduled cycles.
		// Cycle 1 fails fast in 1 PUT (zero SDK retries) and trips the 5-minute cooldown circuit breaker;
		// Cycle 2 short-circuits before issuing any S3 PUT. Local segment stays intact even with prune=true.
		suiteHarness.proxy.SetRule(injectQuota507Rule())

		quotaReg, err := runLifecycleOffloadWithRegistry(replica, suiteHarness.proxy.URL(), true, 2)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var put507Attempts int
		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodPut {
				put507Attempts++
				gomega.Expect(req.StatusCode).To(gomega.Equal(http.StatusInsufficientStorage))
			}
		}
		gomega.Expect(put507Attempts).To(gomega.Equal(1), "HTTP 507 must fail in 1 PUT with zero SDK retries and trip cooldown on cycle 2")

		_, localStatErr := os.Stat(localSegPath)
		gomega.Expect(localStatErr).NotTo(gomega.HaveOccurred(), "local segment must remain intact after 507 quota rejection")

		manifests, err := directFS.List(ctx, manifestPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests).To(gomega.BeEmpty(), "no manifest may commit after 507 failure")

		quotaMetrics := scrapePrometheusMetrics(quotaReg)
		groupLabel := fmt.Sprintf(`group="%s"`, groupName)
		targetLabel := fmt.Sprintf(`target="%s"`, suiteHarness.bucket)

		quotaCount, found := findMetricValue(quotaMetrics, "banyandb_lifecycle_remote_quota_exceeded_total", groupLabel, targetLabel)
		gomega.Expect(found).To(gomega.BeTrue(), "missing banyandb_lifecycle_remote_quota_exceeded_total in:\n%s", quotaMetrics)
		gomega.Expect(quotaCount).To(gomega.Equal(1.0))

		pendingBytes, found := findMetricValue(quotaMetrics, "banyandb_lifecycle_pending_upload_bytes", groupLabel)
		gomega.Expect(found).To(gomega.BeTrue(), "missing banyandb_lifecycle_pending_upload_bytes")
		gomega.Expect(pendingBytes).To(gomega.BeNumerically(">", 0))

		_, found = findMetricValue(quotaMetrics, "banyandb_lifecycle_oldest_pending_segment_seconds", groupLabel)
		gomega.Expect(found).To(gomega.BeTrue(), "missing banyandb_lifecycle_oldest_pending_segment_seconds")

		freeDiskBytes, found := findMetricValue(quotaMetrics, "banyandb_storage_local_disk_free_bytes")
		gomega.Expect(found).To(gomega.BeTrue(), "missing banyandb_storage_local_disk_free_bytes")
		gomega.Expect(freeDiskBytes).To(gomega.BeNumerically(">", 0))

		// Cross-check reported storage_local_disk_free_bytes against live host disk usage.
		hostUsage, err := disk.Usage(replica.dataRoot)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(freeDiskBytes).To(gomega.BeNumerically("<=", float64(hostUsage.Total)))

		// Phase 2: Inject transient 503 SlowDown burst (first 2 PUTs throttled), then allow recovery.
		// Verify AWS SDK retries with backoff, upload + manifest commit succeed, local segment is pruned,
		// and pending backlog gauges clear to 0.
		suiteHarness.proxy.Reset()
		var slowDownCount atomic.Int32
		suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
			if r.Method == http.MethodPut && slowDownCount.Add(1) <= 2 {
				return faultAction{
					shortCircuitStatus: http.StatusServiceUnavailable,
					shortCircuitBody:   s3SlowDownXML,
				}
			}
			return faultAction{}
		})

		recoverReg, err := runLifecycleOffloadWithRegistry(replica, suiteHarness.proxy.URL(), true, 0)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())

		var saw503, saw200Manifest int
		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodPut && req.StatusCode == http.StatusServiceUnavailable {
				saw503++
			}
			if req.Method == http.MethodPut &&
				strings.Contains(req.Path, "/manifests/") &&
				strings.HasSuffix(req.Path, ".snp") &&
				req.StatusCode == http.StatusOK {
				saw200Manifest++
			}
		}
		gomega.Expect(saw503).To(gomega.Equal(2), "proxy must have injected 2 transient 503 SlowDown responses")
		gomega.Expect(saw200Manifest).To(gomega.Equal(1), "manifest commit must succeed after 503 recovery")

		manifests, err = directFS.List(ctx, manifestPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests).To(gomega.HaveLen(1))

		_, localStatErr = os.Stat(localSegPath)
		gomega.Expect(os.IsNotExist(localStatErr)).To(gomega.BeTrue(), "local segment must be pruned once offload succeeds")

		recoverMetrics := scrapePrometheusMetrics(recoverReg)
		clearedPending, found := findMetricValue(recoverMetrics, "banyandb_lifecycle_pending_upload_bytes", groupLabel)
		gomega.Expect(found).To(gomega.BeTrue(), "missing banyandb_lifecycle_pending_upload_bytes after recovery")
		gomega.Expect(clearedPending).To(gomega.Equal(0.0))

		clearedOldest, found := findMetricValue(recoverMetrics, "banyandb_lifecycle_oldest_pending_segment_seconds", groupLabel)
		gomega.Expect(found).To(gomega.BeTrue(), "missing banyandb_lifecycle_oldest_pending_segment_seconds after recovery")
		gomega.Expect(clearedOldest).To(gomega.Equal(0.0))

		freeAfter, found := findMetricValue(recoverMetrics, "banyandb_storage_local_disk_free_bytes")
		gomega.Expect(found).To(gomega.BeTrue(), "missing banyandb_storage_local_disk_free_bytes after recovery")
		gomega.Expect(freeAfter).To(gomega.BeNumerically(">", 0))

		ginkgo.GinkgoWriter.Printf("I-3 verified: 507(1 PUT across 2 cycles, quota_total=%.0f, pending=%.0fB) -> 503x%d recovery(pending=%.0fB, free=%.0fB)\n",
			quotaCount, pendingBytes, saw503, clearedPending, freeAfter)
	})
})
