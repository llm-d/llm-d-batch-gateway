// Copyright 2026 The llm-d Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package e2e_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openai/openai-go/v3"
)

const (
	// upgradeBatchRequests and upgradeMaxTokens size each batch so that it
	// is still running when a rollout starts: with the dev-deploy sim-model
	// (100 ms per output token) one request takes about 10 s.
	upgradeBatchRequests = 30
	upgradeMaxTokens     = 100
	// upgradeSubmitInterval spaces the batches submitted during a rollout.
	upgradeSubmitInterval = 5 * time.Second
	// upgradeTestBudget bounds the whole test, so with dev-deploy it fits
	// the CI job's 60 m limit. Each rollout has its own Helm timeout.
	upgradeTestBudget     = 40 * time.Minute
	upgradeRolloutTimeout = "6m"
	// upgradePhaseMinimum is the budget a phase needs to start: up to 5 m for
	// its first batch to start, up to 8 m for the rollout (runHelm), and a
	// few minutes for its batches to finish.
	upgradePhaseMinimum = 16 * time.Minute
)

// TestUpgrade upgrades a release of the previous version to this checkout's
// chart and images under traffic, then rolls it back, and checks that every
// batch accepted before or during each rollout completes with all of its
// requests accounted for.
//
// It needs a release installed by `UPGRADE_FROM_VERSION=<version> make
// dev-deploy`, and runs only when TEST_UPGRADE_FROM_VERSION names that
// version. TEST_UPGRADE_TO_IMAGE_TAG is the tag of the locally built images
// (dev-deploy's IMAGE_TAG).
func TestUpgrade(t *testing.T) {
	from := os.Getenv("TEST_UPGRADE_FROM_VERSION")
	if from == "" {
		t.Skip("TEST_UPGRADE_FROM_VERSION not set")
	}
	toTag := getEnvOrDefault("TEST_UPGRADE_TO_IMAGE_TAG", "0.0.1")
	fromTag := "v" + from
	for _, tool := range []string{"kubectl", "helm"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Fatalf("%s is required: %v", tool, err)
		}
	}
	deadline := time.Now().Add(upgradeTestBudget)
	waitForServerUp(t, testApiserverURL, time.Minute)

	chart, fromRevision := helmReleaseChartAndRevision(t)
	if chart != "batch-gateway-"+from {
		t.Fatalf("release %s runs chart %s, want batch-gateway-%s", testHelmRelease, chart, from)
	}
	requireReleaseImages(t, fromTag)

	t.Run("Upgrade", func(t *testing.T) {
		requireTimeLeft(t, deadline)
		before := submitUpgradeBatches(t, "pre-upgrade", 3)
		valuesFile := saveReleaseValues(t)
		during := duringRollout(t, "during-upgrade", func() {
			helmUpgradeToCheckout(t, valuesFile, toTag)
		})
		requireCarriedAcrossRollout(t, before[0])
		requireReleaseImages(t, toTag)
		requireUpgradeBatchesComplete(t, append(before, during...), deadline)
	})

	t.Run("Rollback", func(t *testing.T) {
		requireTimeLeft(t, deadline)
		before := submitUpgradeBatches(t, "pre-rollback", 3)
		during := duringRollout(t, "during-rollback", func() {
			helmRollback(t, fromRevision)
		})
		requireCarriedAcrossRollout(t, before[0])
		requireReleaseImages(t, fromTag)
		requireUpgradeBatchesComplete(t, append(before, during...), deadline)
	})
}

// requireTimeLeft fails unless the test budget still has room for a phase.
func requireTimeLeft(t *testing.T, deadline time.Time) {
	t.Helper()
	if left := time.Until(deadline); left < upgradePhaseMinimum {
		t.Fatalf("%v of the %v test budget left, a phase needs %v", left.Round(time.Second), upgradeTestBudget, upgradePhaseMinimum)
	}
}

// upgradeBatch is a batch the test submitted. Its custom_ids are label-0 to
// label-(upgradeBatchRequests-1).
type upgradeBatch struct {
	id    string
	label string
}

// submitUpgradeBatches submits n batches and waits until the first one is in
// progress, so the rollout that follows starts while work is running.
func submitUpgradeBatches(t *testing.T, label string, n int) []upgradeBatch {
	t.Helper()
	client := newClient()
	batches := make([]upgradeBatch, 0, n)
	for i := range n {
		b, err := submitUpgradeBatch(client, fmt.Sprintf("%s-%d", label, i+1))
		if err != nil {
			t.Fatalf("submit %s batch %d: %v", label, i+1, err)
		}
		batches = append(batches, b)
	}
	waitForBatchStatus(t, batches[0].id, 5*time.Minute, openai.BatchStatusInProgress)
	return batches
}

// duringRollout runs rollout while submitting a batch every
// upgradeSubmitInterval, and returns the batches that were accepted. A
// rejected submission is logged, not failed: the API server can refuse
// requests for a moment while its pods are replaced. A batch submitted after
// the first tick (so after Helm started replacing pods) must be accepted
// before the rollout returns; a submission accepted after it returned is still
// returned and checked.
func duringRollout(t *testing.T, label string, rollout func()) []upgradeBatch {
	t.Helper()
	// rolledOut is closed when rollout returns, stop when the submitter has
	// to stop.
	rolledOut := make(chan struct{})
	stop := make(chan struct{})
	var (
		accepted []upgradeBatch
		// inRollout counts batches submitted after the first one, which
		// starts before Helm does anything, and accepted before rollout
		// returned.
		inRollout int
		rejected  []error
		wg        sync.WaitGroup
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		client := newClient()
		ticker := time.NewTicker(upgradeSubmitInterval)
		defer ticker.Stop()
		for i := 1; ; i++ {
			// Check before each submission, also when the ticker and stop
			// are ready at the same time: start none once the rollout has
			// returned or the test is stopping.
			select {
			case <-rolledOut:
				return
			case <-stop:
				return
			default:
			}
			b, err := submitUpgradeBatch(client, fmt.Sprintf("%s-%d", label, i))
			if err != nil {
				rejected = append(rejected, fmt.Errorf("submission %d: %w", i, err))
			} else {
				accepted = append(accepted, b)
				select {
				case <-rolledOut:
				default:
					if i > 1 {
						inRollout++
					}
				}
			}
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
		}
	}()
	// Stop the submitter even when rollout fails the test.
	stopped := false
	stopSubmitter := func() {
		if !stopped {
			stopped = true
			close(stop)
			wg.Wait()
		}
	}
	defer stopSubmitter()

	start := time.Now()
	rollout()
	close(rolledOut)
	t.Logf("%s rollout took %s", label, time.Since(start).Round(time.Second))
	stopSubmitter()

	for _, err := range rejected {
		t.Logf("%s rejected: %v", label, err)
	}
	t.Logf("%s: %d batches accepted (%d submitted after the first and accepted before the rollout returned), %d submissions rejected",
		label, len(accepted), inRollout, len(rejected))
	if inRollout == 0 {
		t.Fatalf("%s: no batch submitted after the first was accepted before the rollout returned", label)
	}
	return accepted
}

// requireCarriedAcrossRollout fails unless b, which was in progress before a
// rollout, was still running when the new processor pod started: it is still in
// progress or finalizing after the rollout (the old pod is gone, so the new one
// carries it), or it completed after that pod started. So the
// rollout replaced the processor under running work rather than between
// batches. Helm waits for every workload, so the batch can complete on the new
// processor before the rollout returns.
func requireCarriedAcrossRollout(t *testing.T, b upgradeBatch) {
	t.Helper()
	got, err := newClient().Batches.Get(context.Background(), b.id)
	if err != nil {
		t.Fatalf("retrieve batch %s: %v", b.id, err)
	}
	switch got.Status {
	case openai.BatchStatusInProgress, openai.BatchStatusFinalizing:
		t.Logf("batch %s is still %s after the rollout (completed=%d)", b.id, got.Status, got.RequestCounts.Completed)
	case openai.BatchStatusCompleted:
		started := processorPodStartTime(t)
		if got.CompletedAt < started.Unix() {
			t.Fatalf("batch %s completed at %s, before the processor pod started at %s: the rollout did not interrupt running work",
				b.id, time.Unix(got.CompletedAt, 0).UTC(), started.UTC())
		}
		t.Logf("batch %s completed at %s, after the processor pod started at %s",
			b.id, time.Unix(got.CompletedAt, 0).UTC(), started.UTC())
	default:
		t.Fatalf("batch %s is %s after the rollout, want %s, %s, or %s on the new processor",
			b.id, got.Status, openai.BatchStatusInProgress, openai.BatchStatusFinalizing, openai.BatchStatusCompleted)
	}
}

// processorPodStartTime returns when the release's processor pod started.
func processorPodStartTime(t *testing.T) time.Time {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pod := testHelmRelease + "-processor-0"
	out, err := exec.CommandContext(ctx, "kubectl", "get", "pod", pod, "-n", testNamespace,
		"-o", "jsonpath={.status.startTime}").CombinedOutput()
	if err != nil {
		t.Fatalf("get pod %s: %v\n%s", pod, err, out)
	}
	started, err := time.Parse(time.RFC3339, strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("pod %s start time %q: %v", pod, out, err)
	}
	return started
}

// submitUpgradeBatch uploads an input file and creates a batch from it.
func submitUpgradeBatch(client *openai.Client, label string) (upgradeBatch, error) {
	var b strings.Builder
	for i := range upgradeBatchRequests {
		fmt.Fprintf(&b,
			`{"custom_id":"%s-%d","method":"POST","url":"/v1/chat/completions","body":{"model":"%s","max_tokens":%d,"messages":[{"role":"user","content":"Tell me a story %d"}]}}`+"\n",
			label, i, testModel, upgradeMaxTokens, i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	file, err := client.Files.New(ctx, openai.FileNewParams{
		File:    openai.File(strings.NewReader(b.String()), fmt.Sprintf("%s-%s.jsonl", label, testRunID), "application/jsonl"),
		Purpose: openai.FilePurposeBatch,
	})
	if err != nil {
		return upgradeBatch{}, fmt.Errorf("upload input file: %w", err)
	}
	batch, err := client.Batches.New(ctx, openai.BatchNewParams{
		InputFileID:      file.ID,
		Endpoint:         openai.BatchNewParamsEndpointV1ChatCompletions,
		CompletionWindow: openai.BatchNewParamsCompletionWindow24h,
		Metadata:         testBatchMetadata,
	})
	if err != nil {
		return upgradeBatch{}, fmt.Errorf("create batch: %w", err)
	}
	return upgradeBatch{id: batch.ID, label: label}, nil
}

// requireUpgradeBatchesComplete waits for every batch and checks that it
// completed with each of its own requests in its output or error file.
//
// A request may fail only when MarkEntryInFlight hit a PostgreSQL deadlock:
// every component reruns the schema DDL at startup, and on a live database it
// can deadlock with the processor's entry writes (#652). Remove this
// exception once retrying deadlock victims (#825) is in the previous release.
func requireUpgradeBatchesComplete(t *testing.T, batches []upgradeBatch, deadline time.Time) {
	t.Helper()
	seen := make(map[string]bool, len(batches))
	for _, ub := range batches {
		if seen[ub.id] {
			t.Errorf("batch %s was returned for two submissions", ub.id)
			continue
		}
		seen[ub.id] = true

		left := time.Until(deadline)
		if left <= 0 {
			t.Fatalf("batches did not finish within the test budget of %v", upgradeTestBudget)
		}
		b := waitForTerminalBatch(t, ub.id, left)
		if b.Status != openai.BatchStatusCompleted {
			t.Errorf("batch %s ended %q, want %q", ub.id, b.Status, openai.BatchStatusCompleted)
			continue
		}
		if b.RequestCounts.Total != upgradeBatchRequests {
			t.Errorf("batch %s has %d requests, want %d", ub.id, b.RequestCounts.Total, upgradeBatchRequests)
		}
		res := fetchBatchResults(t, b)
		validateBatchResults(t, b, res)
		want := make(map[string]bool, upgradeBatchRequests)
		for i := range upgradeBatchRequests {
			want[fmt.Sprintf("%s-%d", ub.label, i)] = true
		}
		got := make(map[string]bool, upgradeBatchRequests)
		for _, line := range strings.Split(strings.TrimSpace(res.OutputBody+"\n"+res.ErrorBody), "\n") {
			if line == "" {
				continue
			}
			var out batchResultLine
			if err := json.Unmarshal([]byte(line), &out); err != nil {
				continue // reported by validateBatchResults
			}
			switch {
			case !want[out.CustomID]:
				t.Errorf("batch %s (%s) has a result for custom_id %q it was not given", ub.id, ub.label, out.CustomID)
			case got[out.CustomID]:
				t.Errorf("batch %s has two results for custom_id %q", ub.id, out.CustomID)
			}
			got[out.CustomID] = true
			if out.Error == nil {
				continue
			}
			if strings.HasPrefix(out.Error.Message, "MarkEntryInFlight: ") && strings.Contains(out.Error.Message, "SQLSTATE 40P01") {
				t.Logf("batch %s: request %s failed with a deadlock (#652): %s", ub.id, out.CustomID, out.Error.Message)
				continue
			}
			t.Errorf("batch %s: request %s failed: %s: %s", ub.id, out.CustomID, out.Error.Code, out.Error.Message)
		}
		for id := range want {
			if !got[id] {
				t.Errorf("batch %s has no result for custom_id %q", ub.id, id)
			}
		}
	}
}

// helmReleaseChartAndRevision returns the chart (name-version) and revision
// of the deployed release.
func helmReleaseChartAndRevision(t *testing.T) (string, int) {
	t.Helper()
	out := runHelm(t, "list", "-n", testNamespace, "--filter", "^"+testHelmRelease+"$", "-o", "json")
	var releases []struct {
		Chart    string `json:"chart"`
		Revision string `json:"revision"`
	}
	if err := json.Unmarshal(out, &releases); err != nil || len(releases) != 1 {
		t.Fatalf("find release %s: %v\n%s", testHelmRelease, err, out)
	}
	rev, err := strconv.Atoi(releases[0].Revision)
	if err != nil {
		t.Fatalf("release %s revision %q: %v", testHelmRelease, releases[0].Revision, err)
	}
	return releases[0].Chart, rev
}

// saveReleaseValues writes the values the release was installed with to a
// file, so the upgrade keeps them.
func saveReleaseValues(t *testing.T) string {
	t.Helper()
	values := runHelm(t, "get", "values", testHelmRelease, "-n", testNamespace, "-o", "yaml")
	valuesFile := filepath.Join(t.TempDir(), "values.yaml")
	if err := os.WriteFile(valuesFile, values, 0o600); err != nil {
		t.Fatalf("write values file: %v", err)
	}
	return valuesFile
}

// helmUpgradeToCheckout upgrades the release to this checkout's chart and the
// locally built images, keeping the values in valuesFile.
func helmUpgradeToCheckout(t *testing.T, valuesFile, tag string) {
	t.Helper()
	runHelm(t, "upgrade", testHelmRelease, testChartPath, "-n", testNamespace, "-f", valuesFile,
		"--set", "apiserver.image.tag="+tag,
		"--set", "processor.image.tag="+tag,
		"--set", "gc.image.tag="+tag,
		"--wait", "--timeout", upgradeRolloutTimeout)
}

func helmRollback(t *testing.T, revision int) {
	t.Helper()
	runHelm(t, "rollback", testHelmRelease, strconv.Itoa(revision), "-n", testNamespace,
		"--wait", "--timeout", upgradeRolloutTimeout)
}

func runHelm(t *testing.T, args ...string) []byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	t.Logf("helm %s", strings.Join(args, " "))
	out, err := exec.CommandContext(ctx, "helm", args...).Output()
	if err != nil {
		var stderr string
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			stderr = string(ee.Stderr)
		}
		t.Fatalf("helm %s: %v%s\n%s", args[0], err, execContextFailureHint(err), stderr)
	}
	return out
}

// requireReleaseImages checks that the apiserver, processor and gc workloads of
// the release exist and run images with the given tag.
func requireReleaseImages(t *testing.T, tag string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "kubectl", "get", "deployment,statefulset", "-n", testNamespace,
		"-l", "app.kubernetes.io/instance="+testHelmRelease,
		"-o", `jsonpath={range .items[*]}{.metadata.name}={.spec.template.spec.containers[0].image}{"\n"}{end}`,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("list release workloads: %v\n%s", err, out)
	}
	images := make(map[string]string)
	for _, line := range strings.Fields(string(out)) {
		name, image, _ := strings.Cut(line, "=")
		images[name] = image
	}
	for _, component := range []string{"apiserver", "processor", "gc"} {
		name := testHelmRelease + "-" + component
		image, ok := images[name]
		if !ok {
			t.Errorf("release %s has no workload %s", testHelmRelease, name)
			continue
		}
		if !strings.HasSuffix(image, ":"+tag) {
			t.Errorf("workload %s runs %s, want image tag %s", name, image, tag)
		}
	}
}
