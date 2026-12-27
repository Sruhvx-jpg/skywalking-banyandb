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
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"

	"github.com/apache/skywalking-banyandb/pkg/fs/remote"
)

type lifecycleResumeResultJSON struct {
	Group    string   `json:"group"`
	Segment  string   `json:"segment"`
	Mode     string   `json:"mode"`
	Action   string   `json:"action"`
	Released []string `json:"released"`
}

func resolveRepoRoot() string {
	root, err := filepath.Abs(filepath.Join("..", "..", "..", ".."))
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	_, statErr := os.Stat(filepath.Join(root, "go.mod"))
	gomega.Expect(statErr).NotTo(gomega.HaveOccurred(), "expected go.mod at repo root %s", root)
	return root
}

func buildBinary(repoRoot, pkgPath, outPath string) {
	// #nosec G204 -- building repo-local test binaries with fixed package paths.
	cmd := exec.Command("go", "build", "-o", outPath, pkgPath)
	cmd.Dir = repoRoot
	var out bytes.Buffer
	cmd.Stdout = &out
	cmd.Stderr = &out
	err := cmd.Run()
	gomega.Expect(err).NotTo(gomega.HaveOccurred(), "go build %s failed: %s", pkgPath, out.String())
}

func lifecycleSubprocessArgs(node *dataReplicaNode, runDir, s3Endpoint, resumeMode string, pruneLocal bool) []string {
	return []string{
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
		"--lifecycle-resume-mode=" + resumeMode,
		"--s3-endpoint", s3Endpoint,
		"--s3-use-path-style=true",
	}
}

// runLifecycleAndSIGKILLOnPut starts the compiled lifecycle binary, intercepts the Nth PUT matching
// cloudPrefix via s3FaultProxy.beforeForward, sends a real syscall.SIGKILL to the child process,
// and waits for clean signal exit and proxy handler completion.
func runLifecycleAndSIGKILLOnPut(
	lifecycleBin string,
	args []string,
	cloudPrefix string,
	targetPutOrdinal int32,
) {
	var (
		putCount     atomic.Int32
		arrivedOnce  sync.Once
		putArrivedCh = make(chan struct{})
		killDoneCh   = make(chan struct{})
	)

	suiteHarness.proxy.Reset()
	suiteHarness.proxy.SetRule(func(r *http.Request) faultAction {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, cloudPrefix) {
			if putCount.Add(1) == targetPutOrdinal {
				return faultAction{
					beforeForward: func(_ *http.Request, _ []byte) {
						arrivedOnce.Do(func() { close(putArrivedCh) })
						<-killDoneCh
					},
					shortCircuitStatus: http.StatusInternalServerError,
					shortCircuitBody:   s3InternalErrorXML,
				}
			}
		}
		return faultAction{}
	})

	// #nosec G204 -- lifecycleBin is freshly built in a test temp directory.
	cmd := exec.Command(lifecycleBin, args...)
	cmd.Env = os.Environ()
	var logs bytes.Buffer
	cmd.Stdout = &logs
	cmd.Stderr = &logs
	gomega.Expect(cmd.Start()).To(gomega.Succeed())

	waitDoneCh := make(chan error, 1)
	go func() {
		waitDoneCh <- cmd.Wait()
	}()

	var waitErr error
	select {
	case <-putArrivedCh:
		gomega.Expect(cmd.Process.Signal(syscall.SIGKILL)).To(gomega.Succeed())
		waitErr = <-waitDoneCh
		close(killDoneCh)
	case waitErr = <-waitDoneCh:
		close(killDoneCh)
		ginkgo.Fail(fmt.Sprintf("lifecycle exited before PUT #%d arrived: err=%v\nlogs:\n%s", targetPutOrdinal, waitErr, logs.String()))
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Signal(syscall.SIGKILL)
		<-waitDoneCh
		close(killDoneCh)
		ginkgo.Fail(fmt.Sprintf("timed out waiting for PUT #%d\nlogs:\n%s", targetPutOrdinal, logs.String()))
	}

	gomega.Expect(waitErr).To(gomega.HaveOccurred(), "SIGKILLed process must exit with signal error")
	var exitErr *exec.ExitError
	gomega.Expect(errors.As(waitErr, &exitErr)).To(gomega.BeTrue(), "expected *exec.ExitError, got %T: %v", waitErr, waitErr)
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	gomega.Expect(ok).To(gomega.BeTrue())
	gomega.Expect(ws.Signaled()).To(gomega.BeTrue(), "process must have terminated by signal, logs:\n%s", logs.String())
	gomega.Expect(ws.Signal()).To(gomega.Equal(syscall.SIGKILL))

	// Wait until the intercepted PUT handler finishes recording into proxy before the caller resets the proxy.
	gomega.Eventually(func() bool {
		for _, req := range suiteHarness.proxy.Requests() {
			if req.Method == http.MethodPut && req.StatusCode == http.StatusInternalServerError {
				return true
			}
		}
		return false
	}, 5*time.Second, 10*time.Millisecond).Should(gomega.BeTrue())
}

var _ = ginkgo.Describe("I-6 True Multi-Process SIGKILL Recovery & bydbctl Resume E2E", func() {
	ginkgo.AfterEach(func() {
		suiteHarness.proxy.Reset()
	})

	ginkgo.It("recovers across real SIGKILL (WriteAtomic checkpoint + stale compact scratch sweep) and releases crash-loop halt via bydbctl", func() {
		ctx := context.Background()
		suiteHarness.proxy.Reset()

		repoRoot := resolveRepoRoot()
		binDir, err := os.MkdirTemp("", "banyandb-i6-bins-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(binDir) })

		lifecycleBin := filepath.Join(binDir, "lifecycle")
		bydbctlBin := filepath.Join(binDir, "bydbctl")
		buildBinary(repoRoot, "./banyand/cmd/lifecycle", lifecycleBin)
		buildBinary(repoRoot, "./bydbctl/cmd/cli", bydbctlBin)

		const (
			groupName   = "i6_sigkill_metrics"
			measureName = "cpu_usage"
		)
		cloudPrefix := nextTestPrefix("i6-sigkill")

		replica := startDataCloudReplica(groupName, measureName, suiteHarness.bucket, cloudPrefix)
		ginkgo.DeferCleanup(replica.closeFn)

		directFS, err := suiteHarness.newDirectFS(ctx, cloudPrefix)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		statFS, ok := directFS.(remote.StatFS)
		gomega.Expect(ok).To(gomega.BeTrue())

		runDir, err := os.MkdirTemp("", "banyandb-i6-run-")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		ginkgo.DeferCleanup(func() { _ = os.RemoveAll(runDir) })

		// --- Phase 1: Real SIGKILL mid-upload on PUT #2 ---
		tenDaysAgo := time.Now().UTC().Truncate(time.Hour).Add(-10 * 24 * time.Hour)
		segName1, srcParts1 := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, tenDaysAgo, 3, 4, 0)
		gomega.Expect(srcParts1).To(gomega.BeNumerically(">=", 3))

		args := lifecycleSubprocessArgs(replica, runDir, suiteHarness.proxy.URL(), "auto", true)
		runLifecycleAndSIGKILLOnPut(lifecycleBin, args, cloudPrefix, 2)

		// Verify POSIX WriteAtomic checkpoint survived SIGKILL with 1 completed file.
		cpPath1 := cloudCheckpointPath(runDir, groupName, segName1, 0)
		cp1, err := readCloudCheckpoint(cpPath1)
		gomega.Expect(err).NotTo(gomega.HaveOccurred(), "WriteAtomic checkpoint must survive SIGKILL")
		gomega.Expect(cp1.CompletedFiles).To(gomega.HaveLen(1))
		gomega.Expect(cp1.Halted).To(gomega.BeFalse())

		var preKillKey string
		for _, entry := range cp1.CompletedFiles {
			preKillKey = "/" + path.Join(suiteHarness.bucket, cloudPrefix, entry.RemoteKey)
		}
		gomega.Expect(preKillKey).NotTo(gomega.BeEmpty())

		// Verify leaked banyandb-cloud-compact-* scratch dir exists because defer cleanup() never ran.
		leakedScratchDirs, err := filepath.Glob(filepath.Join(replica.scratchDir, "banyandb-cloud-compact-*"))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(leakedScratchDirs).NotTo(gomega.BeEmpty(), "SIGKILL mid-upload must leave leaked banyandb-cloud-compact-* scratch dir")

		replicaPrefix1 := path.Join("measure", groupName, segName1, "shard-0", "replicas", replica.nodeID) + "/"
		manifests1, err := directFS.List(ctx, replicaPrefix1+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests1).To(gomega.BeEmpty())

		localSegPath1 := filepath.Join(replica.dataRoot, "measure", "data", groupName, segName1)
		_, statErr1 := os.Stat(localSegPath1)
		gomega.Expect(statErr1).NotTo(gomega.HaveOccurred())

		// --- Phase 2: Restart real compiled lifecycle binary in auto mode ---
		suiteHarness.proxy.Reset()
		// #nosec G204 -- lifecycleBin is freshly built in a test temp directory.
		resumeCmd := exec.Command(lifecycleBin, args...)
		resumeCmd.Env = os.Environ()
		var resumeLogs bytes.Buffer
		resumeCmd.Stdout = &resumeLogs
		resumeCmd.Stderr = &resumeLogs
		gomega.Expect(resumeCmd.Run()).To(gomega.Succeed(), "auto resume binary must exit 0:\n%s", resumeLogs.String())

		// Stale scratch dir from the SIGKILLed process must be cleaned up on startup (and new run cleaned its own).
		for _, leaked := range leakedScratchDirs {
			_, leakedStatErr := os.Stat(leaked)
			gomega.Expect(os.IsNotExist(leakedStatErr)).To(gomega.BeTrue(), "stale scratch dir %s must be cleaned on startup", leaked)
		}
		remainingScratchDirs, err := filepath.Glob(filepath.Join(replica.scratchDir, "banyandb-cloud-compact-*"))
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(remainingScratchDirs).To(gomega.BeEmpty())

		// Pre-SIGKILL file must be HEAD-verified with 0 duplicate PUTs.
		var preKillHEADs, preKillPUTs, otherPUTs, manifestPUTs int
		for _, req := range suiteHarness.proxy.Requests() {
			if req.Path == preKillKey {
				if req.Method == http.MethodHead {
					preKillHEADs++
				}
				if req.Method == http.MethodPut {
					preKillPUTs++
				}
				continue
			}
			if req.Method == http.MethodPut {
				if strings.Contains(req.Path, "/manifests/") && strings.HasSuffix(req.Path, ".snp") {
					manifestPUTs++
				} else {
					otherPUTs++
				}
			}
		}
		gomega.Expect(preKillHEADs).To(gomega.BeNumerically(">=", 1), "pre-SIGKILL completed file must be verified via HEAD")
		gomega.Expect(preKillPUTs).To(gomega.Equal(0), "pre-SIGKILL completed file must NOT be re-uploaded")
		gomega.Expect(otherPUTs).To(gomega.BeNumerically(">", 0))
		gomega.Expect(manifestPUTs).To(gomega.Equal(1))

		manifests1, err = directFS.List(ctx, replicaPrefix1+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests1).To(gomega.HaveLen(1))
		manifest1, _ := downloadReplicaManifest(ctx, directFS, manifests1[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefix1, manifest1)

		_, statErr1 = os.Stat(localSegPath1)
		gomega.Expect(os.IsNotExist(statErr1)).To(gomega.BeTrue(), "local segment 1 must be pruned after resume")
		_, cpStatErr1 := os.Stat(cpPath1)
		gomega.Expect(os.IsNotExist(cpStatErr1)).To(gomega.BeTrue(), "checkpoint 1 must be deleted after commit")

		// --- Phase 3: Crash-loop escalation + bydbctl lifecycle resume release ---
		elevenDaysAgo := tenDaysAgo.Add(-24 * time.Hour)
		segName2, _ := seedExpiredMeasureBatches(ctx, replica, groupName, measureName, elevenDaysAgo, 2, 3, 200)
		gomega.Expect(segName2).NotTo(gomega.Equal(segName1))
		cpPath2 := cloudCheckpointPath(runDir, groupName, segName2, 0)

		// Initial kill on PUT #1 writes checkpoint (retry_count=0), followed by 3 consecutive recovery kills
		// with zero forward progress (retry_count=1, 2, 3).
		for killIdx := 0; killIdx < 4; killIdx++ {
			runLifecycleAndSIGKILLOnPut(lifecycleBin, args, cloudPrefix, 1)
			cp2, readErr := readCloudCheckpoint(cpPath2)
			gomega.Expect(readErr).NotTo(gomega.HaveOccurred())
			gomega.Expect(cp2.RetryCount).To(gomega.Equal(killIdx))
			gomega.Expect(cp2.Halted).To(gomega.BeFalse())
		}

		// Next run exceeds maxCrashRecoveryRetries (3) -> auto-escalates to halted=true with 0 PUTs.
		suiteHarness.proxy.Reset()
		// #nosec G204 -- lifecycleBin is freshly built in a test temp directory.
		escalateCmd := exec.Command(lifecycleBin, args...)
		escalateCmd.Env = os.Environ()
		var escalateLogs bytes.Buffer
		escalateCmd.Stdout = &escalateLogs
		escalateCmd.Stderr = &escalateLogs
		escalateErr := escalateCmd.Run()
		gomega.Expect(escalateErr).To(gomega.HaveOccurred(), "auto-escalated halted run must exit non-zero")

		for _, req := range suiteHarness.proxy.Requests() {
			gomega.Expect(req.Method).NotTo(gomega.Equal(http.MethodPut), "escalated halt run must issue 0 PUTs")
		}
		cp2Halted, err := readCloudCheckpoint(cpPath2)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(cp2Halted.Halted).To(gomega.BeTrue(), "checkpoint must be marked halted=true after crash-loop escalation")
		gomega.Expect(cp2Halted.Status).To(gomega.Equal("HALTED"))
		gomega.Expect(cp2Halted.RetryCount).To(gomega.Equal(4))

		// Release the halted checkpoint using the real compiled bydbctl CLI binary.
		// #nosec G204 -- bydbctlBin is freshly built in a test temp directory.
		bydbctlCmd := exec.Command(bydbctlBin,
			"lifecycle", "resume",
			"--group", groupName,
			"--segment", segName2,
			"--mode", "auto",
			"--progress-dir", runDir,
		)
		var bydbctlOut, bydbctlErr bytes.Buffer
		bydbctlCmd.Stdout = &bydbctlOut
		bydbctlCmd.Stderr = &bydbctlErr
		gomega.Expect(bydbctlCmd.Run()).To(gomega.Succeed(), "bydbctl lifecycle resume failed: stdout=%s stderr=%s", bydbctlOut.String(), bydbctlErr.String())

		var resumeRes lifecycleResumeResultJSON
		gomega.Expect(json.Unmarshal(bydbctlOut.Bytes(), &resumeRes)).To(gomega.Succeed())
		gomega.Expect(resumeRes.Group).To(gomega.Equal(groupName))
		gomega.Expect(resumeRes.Segment).To(gomega.Equal(segName2))
		gomega.Expect(resumeRes.Mode).To(gomega.Equal("auto"))
		gomega.Expect(resumeRes.Action).To(gomega.Equal("reset_for_auto_resume"))
		gomega.Expect(resumeRes.Released).To(gomega.Equal([]string{filepath.Base(cpPath2)}))

		cp2Released, err := readCloudCheckpoint(cpPath2)
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(cp2Released.Halted).To(gomega.BeFalse())
		gomega.Expect(cp2Released.RetryCount).To(gomega.Equal(0))
		gomega.Expect(cp2Released.Status).To(gomega.Equal("UPLOADING"))

		// Restart real compiled lifecycle binary -> commits segment 2 cleanly and exits 0.
		suiteHarness.proxy.Reset()
		// #nosec G204 -- lifecycleBin is freshly built in a test temp directory.
		finalCmd := exec.Command(lifecycleBin, args...)
		finalCmd.Env = os.Environ()
		var finalLogs bytes.Buffer
		finalCmd.Stdout = &finalLogs
		finalCmd.Stderr = &finalLogs
		gomega.Expect(finalCmd.Run()).To(gomega.Succeed(), "final lifecycle run after bydbctl resume failed:\n%s", finalLogs.String())

		replicaPrefix2 := path.Join("measure", groupName, segName2, "shard-0", "replicas", replica.nodeID) + "/"
		manifests2, err := directFS.List(ctx, replicaPrefix2+"manifests/")
		gomega.Expect(err).NotTo(gomega.HaveOccurred())
		gomega.Expect(manifests2).To(gomega.HaveLen(1))
		manifest2, _ := downloadReplicaManifest(ctx, directFS, manifests2[0])
		verifyManifestFilesInCloud(ctx, statFS, replicaPrefix2, manifest2)

		localSegPath2 := filepath.Join(replica.dataRoot, "measure", "data", groupName, segName2)
		_, statErr2 := os.Stat(localSegPath2)
		gomega.Expect(os.IsNotExist(statErr2)).To(gomega.BeTrue(), "local segment 2 must be pruned after commit")
		_, cpStatErr2 := os.Stat(cpPath2)
		gomega.Expect(os.IsNotExist(cpStatErr2)).To(gomega.BeTrue(), "checkpoint 2 must be deleted after commit")
	})
})
