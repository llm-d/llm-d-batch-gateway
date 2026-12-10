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
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	asyncapi "github.com/llm-d/llm-d-async/api"
	"github.com/openai/openai-go/v3"
	"github.com/redis/go-redis/v9"
)

// With no override, the hard-kill test reads the image from the pod selected
// by TEST_DISPATCHER_POD_SELECTOR. TEST_DISPATCHER_IMAGE can require a specific artifact.
var durableAsyncImage = getEnvOrDefault("TEST_DISPATCHER_IMAGE", "")

type asyncPod struct {
	Name    string
	UID     string
	Image   string
	ImageID string
	Ready   bool
}

type asyncClaimSnapshot struct {
	Owners       map[string]string
	ResultQueues map[string]string
}

// testBatchAPIHardKillRecovery is the composed Kubernetes complement to
// llm-d Async PR #412's component tests. It submits through the public Files
// and Batch APIs, waits until Async has durably moved every request into Redis
// claim state, force-deletes the owning pod, proves the replacement acquired
// new fenced ownership tokens for the same request generations, and validates
// Batch Gateway's terminal counts and externally visible JSONL records.
func testBatchAPIHardKillRecovery(t *testing.T, rdb *redis.Client) {
	selector := asyncPodSelector(getEnvOrDefault("TEST_DISPATCHER_RELEASE", "dispatcher"))
	// Reject bad overrides before touching the cluster: a failure after the
	// force-delete would leave the claims for cleanup to drain.
	reclaimTimeout := hardKillConfig(t, selector)
	ctx := context.Background()
	const requestCount = 2
	var batchID string
	claimKeys := []string{
		gateReqQueue + ":claimed",
		gateReqQueue + ":claim-owners",
		gateReqQueue + ":claims-idx",
	}

	assertRecoveryQueueClean(t, rdb, append([]string{gateReqQueue}, claimKeys...)...)
	assertRecoveryResultQueuesClean(t, rdb)

	previousBudget, err := rdb.Get(ctx, dispatchGateBudgetKey).Result()
	budgetExisted := err == nil
	if err != nil && err != redis.Nil {
		t.Fatalf("read prior dispatch gate budget: %v", err)
	}

	engineReleased := false
	releaseEngine := func() error {
		if engineReleased {
			return nil
		}
		if err := tryPatchEngineConfig(t, testSimService, `{"max_num_seqs":128,"time_to_first_token":50,"inter_token_latency":100}`); err != nil {
			return err
		}
		engineReleased = true
		return nil
	}
	t.Cleanup(func() {
		if err := rdb.Set(context.Background(), dispatchGateBudgetKey, "1.0", 0).Err(); err != nil {
			t.Errorf("cleanup: open dispatch gate: %v", err)
		}
		if err := releaseEngine(); err != nil {
			t.Errorf("cleanup: release recovery engine: %v", err)
		}
		if _, err := waitForReplacementAsyncPod(t, selector, "", 2*time.Minute); err != nil {
			t.Errorf("cleanup: wait for Async pod: %v", err)
		}
		if batchID != "" {
			if err := waitForRecoveryBatchTerminal(batchID, 2*time.Minute); err != nil {
				t.Errorf("cleanup: %v", err)
				return
			}
		}
		if err := waitForRecoveryStateDrainedWithError(rdb, 30*time.Second); err != nil {
			t.Errorf("cleanup: %v; leaving dispatch gate open", err)
			return
		}
		if budgetExisted {
			if err := rdb.Set(context.Background(), dispatchGateBudgetKey, previousBudget, 0).Err(); err != nil {
				t.Errorf("cleanup: restore dispatch gate budget: %v", err)
			}
		} else if err := rdb.Del(context.Background(), dispatchGateBudgetKey).Err(); err != nil {
			t.Errorf("cleanup: remove dispatch gate budget: %v", err)
		}
	})

	if err := rdb.Set(ctx, dispatchGateBudgetKey, "0.0", 0).Err(); err != nil {
		t.Fatalf("close dispatch gate: %v", err)
	}
	// Keep claimed work in flight long enough to observe pod replacement and
	// lease takeover. This changes only the simulator, not Async's lease model.
	patchEngineConfig(t, testSimService, `{"max_num_seqs":1,"time_to_first_token":30000,"inter_token_latency":100}`)
	time.Sleep(2 * time.Second) // redis gate poll interval is 500ms

	customIDs := []string{
		fmt.Sprintf("hard-kill-a-%s", testRunID),
		fmt.Sprintf("hard-kill-b-%s", testRunID),
	}
	lines := make([]string, 0, requestCount)
	for _, customID := range customIDs {
		lines = append(lines, fmt.Sprintf(
			`{"custom_id":%q,"method":"POST","url":"/v1/chat/completions","body":{"model":%q,"max_tokens":5,"messages":[{"role":"user","content":"hard kill recovery"}]}}`,
			customID, gateModel))
	}
	fileID := mustCreateFile(t, fmt.Sprintf("dispatcher-hard-kill-%s.jsonl", testRunID), strings.Join(lines, "\n"))
	batchID = mustCreateBatch(t, fileID)

	waitForRedisCount(t, 30*time.Second, func() (int64, error) {
		return rdb.ZCard(ctx, gateReqQueue).Result()
	}, requestCount, "pending recovery requests")

	var batch *openai.Batch
	countsDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(countsDeadline) {
		batch, err = newClient().Batches.Get(ctx, batchID)
		if err != nil {
			t.Fatalf("retrieve recovery batch: %v", err)
		}
		if terminalBatchStatuses[batch.Status] {
			t.Fatalf("batch reached terminal status %q before dispatch", batch.Status)
		}
		if batch.RequestCounts.Total == requestCount {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if batch.RequestCounts.Total != requestCount {
		t.Fatalf("batch before dispatch: status=%s total=%d, want non-terminal with total=%d",
			batch.Status, batch.RequestCounts.Total, requestCount)
	}

	if err := rdb.Set(ctx, dispatchGateBudgetKey, "1.0", 0).Err(); err != nil {
		t.Fatalf("open dispatch gate: %v", err)
	}
	initialClaims := waitForClaims(t, rdb, requestCount, nil, 30*time.Second)
	originalPod, err := readyAsyncPod(t, selector)
	if err != nil {
		t.Fatal(err)
	}
	runtimeImageID := assertDurableAsyncImage(t, originalPod, "")

	t.Logf("hard-deleting Async pod %s only after %d durable claims were observed", originalPod.Name, len(initialClaims.Owners))
	out, err := exec.Command("kubectl", "delete", "pod", originalPod.Name,
		"--namespace", testNamespace,
		"--grace-period=0", "--force", "--wait=true").CombinedOutput()
	if err != nil {
		t.Fatalf("force-delete Async pod %s: %v\n%s", originalPod.Name, err, out)
	}

	replacementPod, err := waitForReplacementAsyncPod(t, selector, originalPod.UID, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	assertDurableAsyncImage(t, replacementPod, runtimeImageID)
	reclaimed := waitForClaims(t, rdb, requestCount, initialClaims.Owners, reclaimTimeout)
	if !sameStringMap(initialClaims.ResultQueues, reclaimed.ResultQueues) {
		t.Fatalf("result queue routing changed across redelivery: before=%v after=%v",
			initialClaims.ResultQueues, reclaimed.ResultQueues)
	}
	for claimID, previousOwner := range initialClaims.Owners {
		t.Logf("claim takeover: generation=%q previous_owner=%s replacement_owner=%s",
			claimID, previousOwner, reclaimed.Owners[claimID])
	}
	t.Logf("replacement pod %s acquired new fenced owners for all %d request generations", replacementPod.Name, requestCount)

	if err := releaseEngine(); err != nil {
		t.Fatalf("release recovery engine: %v", err)
	}
	finalBatch, results := waitForBatchStatus(t, batchID, 3*time.Minute, openai.BatchStatusCompleted)
	if finalBatch.RequestCounts.Total != requestCount ||
		finalBatch.RequestCounts.Completed != requestCount ||
		finalBatch.RequestCounts.Failed != 0 {
		t.Errorf("terminal counts = total:%d completed:%d failed:%d, want %d/%d/0",
			finalBatch.RequestCounts.Total,
			finalBatch.RequestCounts.Completed,
			finalBatch.RequestCounts.Failed,
			requestCount, requestCount)
	}
	if results == nil {
		t.Fatal("expected terminal output file")
	}
	if finalBatch.OutputFileID == "" || finalBatch.ErrorFileID != "" {
		t.Fatalf("terminal files = output:%q error:%q, want non-empty output and empty error",
			finalBatch.OutputFileID, finalBatch.ErrorFileID)
	}
	if results.OutputLines != requestCount || results.ErrorLines != 0 {
		t.Fatalf("terminal file lines = output:%d error:%d, want %d/0",
			results.OutputLines, results.ErrorLines, requestCount)
	}
	assertUniqueRecoveryRecords(t, results.OutputBody, customIDs)
	t.Logf("terminal files: output=%s error=%s", finalBatch.OutputFileID, finalBatch.ErrorFileID)

	waitForRecoveryStateDrained(t, rdb, 30*time.Second)
	t.Log("Async pending, claim, owner, expiry-index, and result queue depths drained to zero")
	t.Logf("batch %s completed after hard-kill redelivery with %d unique external records", batchID, requestCount)
}

func readyAsyncPod(t *testing.T, selector string) (asyncPod, error) {
	t.Helper()
	pods, err := listAsyncPods(t, selector)
	if err != nil {
		return asyncPod{}, err
	}
	if len(pods) != 1 {
		return asyncPod{}, fmt.Errorf("hard-kill recovery requires exactly one Async pod to prove the claimed work's owner; found %d", len(pods))
	}
	if !pods[0].Ready {
		return asyncPod{}, fmt.Errorf("sole Async pod %s is not ready", pods[0].Name)
	}
	return pods[0], nil
}

// asyncPodSelector selects the Async pods of a Helm release unless
// TEST_DISPATCHER_POD_SELECTOR overrides it.
func asyncPodSelector(release string) string {
	return getEnvOrDefault("TEST_DISPATCHER_POD_SELECTOR", fmt.Sprintf(
		"app.kubernetes.io/instance=%s,app.kubernetes.io/name=llm-d-async", release))
}

func listAsyncPods(t *testing.T, selector string) ([]asyncPod, error) {
	t.Helper()
	out, err := exec.Command("kubectl", "get", "pods",
		"--namespace", testNamespace,
		"--selector", selector,
		"-o", "json").CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("list Async pods: %w\n%s", err, out)
	}

	var list struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
				UID  string `json:"uid"`
			} `json:"metadata"`
			Spec struct {
				Containers []struct {
					Name  string `json:"name"`
					Image string `json:"image"`
				} `json:"containers"`
			} `json:"spec"`
			Status struct {
				Phase      string `json:"phase"`
				Conditions []struct {
					Type   string `json:"type"`
					Status string `json:"status"`
				} `json:"conditions"`
				ContainerStatuses []struct {
					Name    string `json:"name"`
					ImageID string `json:"imageID"`
				} `json:"containerStatuses"`
			} `json:"status"`
		} `json:"items"`
	}
	if err := json.Unmarshal(out, &list); err != nil {
		return nil, fmt.Errorf("decode Async pod list: %w", err)
	}

	pods := make([]asyncPod, 0, len(list.Items))
	for _, item := range list.Items {
		pod := asyncPod{Name: item.Metadata.Name, UID: item.Metadata.UID}
		for _, condition := range item.Status.Conditions {
			if condition.Type == "Ready" && condition.Status == "True" {
				pod.Ready = item.Status.Phase == "Running"
				break
			}
		}
		for _, container := range item.Spec.Containers {
			if container.Name == "llm-d-async" {
				pod.Image = container.Image
				break
			}
		}
		for _, status := range item.Status.ContainerStatuses {
			if status.Name == "llm-d-async" {
				pod.ImageID = status.ImageID
				break
			}
		}
		pods = append(pods, pod)
	}
	return pods, nil
}

func findReadyAsyncPod(t *testing.T, selector, excludedUID string) (asyncPod, error) {
	t.Helper()
	pods, err := listAsyncPods(t, selector)
	if err != nil {
		return asyncPod{}, err
	}
	for _, pod := range pods {
		if pod.UID != excludedUID && pod.Ready {
			return pod, nil
		}
	}
	return asyncPod{}, fmt.Errorf("no ready replacement Async pod found (excluded UID %q)", excludedUID)
}

func waitForReplacementAsyncPod(t *testing.T, selector, excludedUID string, timeout time.Duration) (asyncPod, error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		pod, err := findReadyAsyncPod(t, selector, excludedUID)
		if err == nil {
			return pod, nil
		}
		lastErr = err
		time.Sleep(500 * time.Millisecond)
	}
	return asyncPod{}, fmt.Errorf("Async replacement was not ready within %v: %w", timeout, lastErr)
}

var sha256Digest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// hardKillConfig validates the desired immutable image and reclaim timeout
// before the test submits requests or deletes a pod.
func hardKillConfig(t *testing.T, selector string) time.Duration {
	t.Helper()
	source := "TEST_DISPATCHER_IMAGE"
	if durableAsyncImage == "" {
		source = "selected dispatcher pod"
		pods, err := listAsyncPods(t, selector)
		if err != nil {
			t.Fatalf("read %s image: %v", source, err)
		}
		for _, pod := range pods {
			if pod.Ready {
				durableAsyncImage = pod.Image
				break
			}
		}
	}
	_, digest, _ := strings.Cut(durableAsyncImage, "@")
	if !sha256Digest.MatchString(digest) {
		t.Fatalf("%s image %q must be pinned by a SHA-256 digest (image@sha256:<64 hex>)", source, durableAsyncImage)
	}
	raw := getEnvOrDefault("TEST_DISPATCHER_RECLAIM_TIMEOUT", "30s")
	reclaimTimeout, err := time.ParseDuration(raw)
	if err != nil || reclaimTimeout <= 0 {
		t.Fatalf("TEST_DISPATCHER_RECLAIM_TIMEOUT %q must be a positive duration (e.g. 30s, 6m)", raw)
	}
	return reclaimTimeout
}

// The runtime imageID may name the multi-arch index (kind) or the selected
// platform manifest (OpenShift). Both pods must run the same immutable image.
func assertDurableAsyncImage(t *testing.T, pod asyncPod, originalImageID string) string {
	t.Helper()
	if err := checkDurableAsyncImage(pod, durableAsyncImage, originalImageID); err != nil {
		t.Fatal(err)
	}
	t.Logf("verified Async pod %s image=%s imageID=%s", pod.Name, pod.Image, pod.ImageID)
	return pod.ImageID
}

func checkDurableAsyncImage(pod asyncPod, expectedImage, originalImageID string) error {
	if pod.Image != expectedImage {
		return fmt.Errorf("Async pod %s image = %q, want exact artifact %q", pod.Name, pod.Image, expectedImage)
	}
	_, runtimeDigest, _ := strings.Cut(pod.ImageID, "@")
	if !sha256Digest.MatchString(runtimeDigest) {
		return fmt.Errorf("Async pod %s runtime imageID = %q, want a SHA-256 digest", pod.Name, pod.ImageID)
	}
	if originalImageID != "" && pod.ImageID != originalImageID {
		return fmt.Errorf("Async pod %s runtime imageID = %q, want original imageID %q", pod.Name, pod.ImageID, originalImageID)
	}
	return nil
}

func TestDurableAsyncImageValidation(t *testing.T) {
	index := "sha256:" + strings.Repeat("a", 64)
	child := "sha256:" + strings.Repeat("b", 64)
	other := "sha256:" + strings.Repeat("c", 64)
	image := "ghcr.io/llm-d/llm-d-async:main@" + index
	childID := "ghcr.io/llm-d/llm-d-async@" + child
	for _, tc := range []struct {
		name        string
		pod         asyncPod
		originalID  string
		wantFailure bool
	}{
		{"kind index", asyncPod{Image: image, ImageID: "ghcr.io/llm-d/llm-d-async@" + index}, "", false},
		{"OpenShift child", asyncPod{Image: image, ImageID: childID}, "", false},
		{"replacement same child", asyncPod{Image: image, ImageID: childID}, childID, false},
		{"replacement different child", asyncPod{Image: image, ImageID: "ghcr.io/llm-d/llm-d-async@" + other}, childID, true},
		{"different pod image", asyncPod{Image: "other:tag@" + index, ImageID: childID}, "", true},
		{"missing runtime digest", asyncPod{Image: image, ImageID: "other:tag"}, "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := checkDurableAsyncImage(tc.pod, image, tc.originalID)
			if (got != nil) != tc.wantFailure {
				t.Fatalf("checkDurableAsyncImage() error = %v, wantFailure = %t", got, tc.wantFailure)
			}
		})
	}
}

func waitForClaims(t *testing.T, rdb *redis.Client, want int, previousOwners map[string]string, timeout time.Duration) asyncClaimSnapshot {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	var lastOwners map[string]string
	for time.Now().Before(deadline) {
		owners, err := rdb.HGetAll(ctx, gateReqQueue+":claim-owners").Result()
		if err != nil {
			t.Fatalf("read claim owners: %v", err)
		}
		lastOwners = owners
		if len(owners) != want || !ownersReplaced(previousOwners, owners) {
			time.Sleep(100 * time.Millisecond)
			continue
		}
		claimed, err := rdb.HGetAll(ctx, gateReqQueue+":claimed").Result()
		if err != nil {
			t.Fatalf("read claimed payloads: %v", err)
		}
		indexDepth, err := rdb.ZCard(ctx, gateReqQueue+":claims-idx").Result()
		if err != nil {
			t.Fatalf("read claim expiry index: %v", err)
		}
		pendingDepth, err := rdb.ZCard(ctx, gateReqQueue).Result()
		if err != nil {
			t.Fatalf("read pending queue: %v", err)
		}
		if len(claimed) != want || indexDepth != int64(want) || pendingDepth != 0 {
			time.Sleep(100 * time.Millisecond)
			continue
		}

		resultQueues := make(map[string]string, want)
		for claimID, raw := range claimed {
			owner, ok := owners[claimID]
			if !ok || owner == "" {
				t.Fatalf("claimed request %q has no owner token", claimID)
			}
			var request asyncapi.InternalRequest
			if err := json.Unmarshal([]byte(raw), &request); err != nil {
				t.Fatalf("decode claimed request %q: %v", claimID, err)
			}
			if request.PublicRequest == nil || request.PublicRequest.ReqID() == "" || request.RequestToken == "" {
				t.Fatalf("claimed request %q lacks stable ID or RequestToken", claimID)
			}
			wantClaimID := request.PublicRequest.ReqID() + "\x00" + request.RequestToken
			if claimID != wantClaimID {
				t.Fatalf("claim ID %q does not match request generation %q", claimID, wantClaimID)
			}
			if request.ResultQueueName == "" {
				t.Fatalf("claimed request %q lacks result queue routing", claimID)
			}
			resultQueues[claimID] = request.ResultQueueName
			t.Logf("durable claim: request_id=%s request_token=%s owner=%s result_queue=%s",
				request.PublicRequest.ReqID(), request.RequestToken, owner, request.ResultQueueName)
		}
		return asyncClaimSnapshot{Owners: owners, ResultQueues: resultQueues}
	}
	t.Fatalf("claims did not reach wanted state within %v: owners=%v", timeout, lastOwners)
	return asyncClaimSnapshot{}
}

func ownersReplaced(previous, current map[string]string) bool {
	if previous == nil {
		return true
	}
	if len(previous) != len(current) {
		return false
	}
	for claimID, oldOwner := range previous {
		newOwner, ok := current[claimID]
		if !ok || newOwner == "" || newOwner == oldOwner {
			return false
		}
	}
	return true
}

func assertUniqueRecoveryRecords(t *testing.T, body string, wantCustomIDs []string) {
	t.Helper()
	gotCustomIDs := make([]string, 0, len(wantCustomIDs))
	seenRecordIDs := make(map[string]bool, len(wantCustomIDs))
	for _, raw := range strings.Split(strings.TrimSpace(body), "\n") {
		var record batchResultLine
		if err := json.Unmarshal([]byte(raw), &record); err != nil {
			t.Fatalf("decode recovery output record: %v\n%s", err, raw)
		}
		if record.ID == "" {
			t.Fatal("recovery output contains empty record ID")
		}
		if seenRecordIDs[record.ID] {
			t.Errorf("duplicate external record ID %q", record.ID)
		}
		seenRecordIDs[record.ID] = true
		gotCustomIDs = append(gotCustomIDs, record.CustomID)
	}
	assertSliceEqual(t, wantCustomIDs, gotCustomIDs)
}

func waitForRecoveryStateDrained(t *testing.T, rdb *redis.Client, timeout time.Duration) {
	t.Helper()
	if err := waitForRecoveryStateDrainedWithError(rdb, timeout); err != nil {
		t.Fatal(err)
	}
}

func assertRecoveryQueueClean(t *testing.T, rdb *redis.Client, keys ...string) {
	t.Helper()
	ctx := context.Background()
	for _, key := range keys {
		typeName, err := rdb.Type(ctx, key).Result()
		if err != nil {
			t.Fatalf("read Redis type for %q: %v", key, err)
		}
		var depth int64
		switch typeName {
		case "none":
			continue
		case "zset":
			depth, err = rdb.ZCard(ctx, key).Result()
		case "hash":
			depth, err = rdb.HLen(ctx, key).Result()
		default:
			t.Fatalf("unexpected Redis type %q for recovery key %q", typeName, key)
		}
		if err != nil {
			t.Fatalf("read recovery key %q: %v", key, err)
		}
		if depth != 0 {
			t.Fatalf("recovery key %q is not clean before test: depth=%d", key, depth)
		}
	}
}

func assertRecoveryResultQueuesClean(t *testing.T, rdb *redis.Client) {
	t.Helper()
	depths, err := recoveryResultQueueDepths(context.Background(), rdb)
	if err != nil {
		t.Fatalf("read recovery result queues: %v", err)
	}
	for queue, depth := range depths {
		if depth != 0 {
			t.Fatalf("recovery result queue %q is not clean before test: depth=%d", queue, depth)
		}
	}
}

func waitForRecoveryStateDrainedWithError(rdb *redis.Client, timeout time.Duration) error {
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		pending, err := rdb.ZCard(ctx, gateReqQueue).Result()
		if err != nil {
			return fmt.Errorf("read pending recovery requests: %w", err)
		}
		claimed, err := rdb.HLen(ctx, gateReqQueue+":claimed").Result()
		if err != nil {
			return fmt.Errorf("read claimed recovery requests: %w", err)
		}
		owners, err := rdb.HLen(ctx, gateReqQueue+":claim-owners").Result()
		if err != nil {
			return fmt.Errorf("read recovery claim owners: %w", err)
		}
		indexDepth, err := rdb.ZCard(ctx, gateReqQueue+":claims-idx").Result()
		if err != nil {
			return fmt.Errorf("read recovery claim index: %w", err)
		}
		resultDepths, err := recoveryResultQueueDepths(ctx, rdb)
		if err != nil {
			return err
		}
		resultDepth := int64(0)
		for _, depth := range resultDepths {
			resultDepth += depth
		}
		if pending == 0 && claimed == 0 && owners == 0 && indexDepth == 0 && resultDepth == 0 {
			return nil
		}
		last = fmt.Sprintf("pending=%d claimed=%d owners=%d index=%d results=%v",
			pending, claimed, owners, indexDepth, resultDepths)
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("Async request/claim/result state did not fully drain after %v (%s)", timeout, last)
}

func recoveryResultQueueDepths(ctx context.Context, rdb *redis.Client) (map[string]int64, error) {
	depths := make(map[string]int64)
	iter := rdb.Scan(ctx, 0, gateResultQueue+"*", 0).Iterator()
	for iter.Next(ctx) {
		queue := iter.Val()
		// The durable-delivery producer keeps its claim bookkeeping
		// (result-claimed, result-claim-owners, result-claims-idx) and its
		// bounded ack tombstones under the same route prefix; only the
		// result queues themselves are lists.
		typeName, err := rdb.Type(ctx, queue).Result()
		if err != nil {
			return nil, fmt.Errorf("read Redis type for result route key %q: %w", queue, err)
		}
		if typeName != "list" {
			continue
		}
		depth, err := rdb.LLen(ctx, queue).Result()
		if err != nil {
			return nil, fmt.Errorf("read recovery result queue %q: %w", queue, err)
		}
		depths[queue] = depth
	}
	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("scan recovery result queues: %w", err)
	}
	return depths, nil
}

func waitForRecoveryBatchTerminal(batchID string, timeout time.Duration) error {
	client := newClient()
	deadline := time.Now().Add(timeout)
	var lastStatus openai.BatchStatus
	for time.Now().Before(deadline) {
		batch, err := client.Batches.Get(context.Background(), batchID)
		if err != nil {
			return fmt.Errorf("retrieve recovery batch %s: %w", batchID, err)
		}
		lastStatus = batch.Status
		if terminalBatchStatuses[batch.Status] {
			return nil
		}
		time.Sleep(500 * time.Millisecond)
	}
	return fmt.Errorf("recovery batch %s did not terminate within %v (last status: %q)", batchID, timeout, lastStatus)
}

func waitForRedisCount(t *testing.T, timeout time.Duration, read func() (int64, error), want int64, description string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last int64
	for time.Now().Before(deadline) {
		got, err := read()
		if err != nil {
			t.Fatalf("read %s: %v", description, err)
		}
		last = got
		if got == want {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s = %d, want %d within %v", description, last, want, timeout)
}

func sameStringMap(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for key, value := range a {
		if b[key] != value {
			return false
		}
	}
	return true
}

// TestDispatcherSQL runs the hard-kill scenario on llm-d-async's SQL
// transport. It needs a deployment from
// ENABLE_DISPATCHER=true DISPATCHER_TRANSPORT=sql make dev-deploy.
func TestDispatcherSQL(t *testing.T) {
	if !detectDispatcherDeployed(t) {
		t.Skip("skipping: dispatcher not deployed")
	}
	if transport := deployedAsyncTransport(t); transport != "sql" {
		t.Skipf("skipping: processor async transport is %q, not sql", transport)
	}
	waitForServerUp(t, testApiserverURL, 30*time.Second)

	t.Run("BatchAPIHardKillRecovery", testBatchAPIHardKillRecoverySQL)
}

// sqlQueuedRequest is an async_requests row joined with the lease of its
// partition, as the pinned producer-sql schema stores them: dispatch stamps a
// request with its partition's epoch, and a new partition owner bumps the
// epoch and redelivers what an older epoch left in flight. The schema keys a
// submission by (id, request_token); token keeps request_token out of the
// exported fields, and String leaves it out of logs and failure messages.
type sqlQueuedRequest struct {
	token         string
	DispatchEpoch int64
	Attempt       int64
	Owner         string
	LeaseEpoch    int64
	LeaseLive     bool
}

func (r sqlQueuedRequest) String() string {
	return fmt.Sprintf("{Owner:%s LeaseEpoch:%d LeaseLive:%t DispatchEpoch:%d Attempt:%d}",
		r.Owner, r.LeaseEpoch, r.LeaseLive, r.DispatchEpoch, r.Attempt)
}

// inFlightFor reports whether the request is dispatched at its partition's
// current epoch under a live lease held by a dispatcher on pod. llm-d-async
// names each dispatcher "<hostname>-<random hex>", and a pod's hostname is its name.
func (r sqlQueuedRequest) inFlightFor(pod asyncPod) bool {
	return r.DispatchEpoch > 0 && r.DispatchEpoch == r.LeaseEpoch && r.LeaseLive &&
		strings.HasPrefix(r.Owner, pod.Name+"-")
}

// redeliveredTo reports whether replacement holds every request in owned and
// has dispatched it again: same request_token, another owner, a higher lease
// epoch and a higher attempt. A changed token fails at once: the same ID under
// a new token is a second submission, not a redelivery of the first.
func redeliveredTo(owned, rows map[string]sqlQueuedRequest, replacement asyncPod) (bool, error) {
	done := len(rows) == len(owned)
	for id, row := range rows {
		before, ok := owned[id]
		if !ok {
			done = false
			continue
		}
		if row.token != before.token {
			return false, fmt.Errorf("request %s has a different request_token after the takeover: it was submitted again, not redelivered", id)
		}
		if !row.inFlightFor(replacement) || row.Owner == before.Owner ||
			row.LeaseEpoch <= before.LeaseEpoch || row.Attempt <= before.Attempt {
			done = false
		}
	}
	return done, nil
}

// testBatchAPIHardKillRecoverySQL force-deletes the SQL dispatcher while it
// holds both requests of a batch, with the Processor left running. It proves
// from the database that the deleted pod held the work and that its
// replacement took over the partition leases and redelivered each request
// under its original request token, then checks the batch's terminal counts
// and output records.
func testBatchAPIHardKillRecoverySQL(t *testing.T) {
	selector := asyncPodSelector("dispatcher-sql")
	reclaimTimeout := hardKillConfig(t, selector)
	const requestCount = 2
	var batchID string

	if rows := sqlQueuedRequests(t); len(rows) != 0 {
		t.Fatalf("SQL queue %s holds %d requests before the test: %+v", gateReqQueue, len(rows), rows)
	}
	if depth := sqlResultDepth(t); depth != 0 {
		t.Fatalf("SQL results for %s hold %d rows before the test", gateResultQueue, depth)
	}
	originalPod, err := readyAsyncPod(t, selector)
	if err != nil {
		t.Fatal(err)
	}
	runtimeImageID := assertDurableAsyncImage(t, originalPod, "")

	engineReleased := false
	releaseEngine := func() error {
		if engineReleased {
			return nil
		}
		if err := tryPatchEngineConfig(t, testSimService, `{"max_num_seqs":128,"time_to_first_token":50,"inter_token_latency":100}`); err != nil {
			return err
		}
		engineReleased = true
		return nil
	}
	t.Cleanup(func() {
		if err := releaseEngine(); err != nil {
			t.Errorf("cleanup: release recovery engine: %v", err)
		}
		if _, err := waitForReplacementAsyncPod(t, selector, "", 2*time.Minute); err != nil {
			t.Errorf("cleanup: wait for Async pod: %v", err)
		}
		if batchID != "" {
			if err := waitForRecoveryBatchTerminal(batchID, 2*time.Minute); err != nil {
				t.Errorf("cleanup: %v", err)
			}
		}
	})

	// Keep dispatched work in flight long enough to delete its owner and
	// observe the takeover. The database rows, not this window, are the proof.
	patchEngineConfig(t, testSimService, `{"max_num_seqs":1,"time_to_first_token":30000,"inter_token_latency":100}`)

	customIDs := []string{
		fmt.Sprintf("sql-hard-kill-a-%s", testRunID),
		fmt.Sprintf("sql-hard-kill-b-%s", testRunID),
	}
	lines := make([]string, 0, requestCount)
	for _, customID := range customIDs {
		lines = append(lines, fmt.Sprintf(
			`{"custom_id":%q,"method":"POST","url":"/v1/chat/completions","body":{"model":%q,"max_tokens":5,"messages":[{"role":"user","content":"sql hard kill recovery"}]}}`,
			customID, gateModel))
	}
	fileID := mustCreateFile(t, fmt.Sprintf("dispatcher-sql-hard-kill-%s.jsonl", testRunID), strings.Join(lines, "\n"))
	batchID = mustCreateBatch(t, fileID)

	owned := waitForSQLQueue(t, time.Minute, fmt.Sprintf("%d requests in flight on %s", requestCount, originalPod.Name),
		func(rows map[string]sqlQueuedRequest) bool {
			if len(rows) != requestCount {
				return false
			}
			for _, row := range rows {
				if !row.inFlightFor(originalPod) {
					return false
				}
			}
			return true
		})
	for id, row := range owned {
		t.Logf("before delete: request=%s owner=%s lease_epoch=%d dispatch_epoch=%d attempt=%d",
			id, row.Owner, row.LeaseEpoch, row.DispatchEpoch, row.Attempt)
	}

	t.Logf("hard-deleting Async pod %s (uid %s) while it holds %d SQL requests", originalPod.Name, originalPod.UID, requestCount)
	out, err := exec.Command("kubectl", "delete", "pod", originalPod.Name,
		"--namespace", testNamespace,
		"--grace-period=0", "--force", "--wait=true").CombinedOutput()
	if err != nil {
		t.Fatalf("force-delete Async pod %s: %v\n%s", originalPod.Name, err, out)
	}

	replacementPod, err := waitForReplacementAsyncPod(t, selector, originalPod.UID, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	assertDurableAsyncImage(t, replacementPod, runtimeImageID)
	redelivered := waitForSQLQueue(t, reclaimTimeout, fmt.Sprintf("lease takeover and redelivery by %s", replacementPod.Name),
		func(rows map[string]sqlQueuedRequest) bool {
			done, err := redeliveredTo(owned, rows, replacementPod)
			if err != nil {
				t.Fatal(err)
			}
			return done
		})
	for id, row := range redelivered {
		t.Logf("after takeover: request=%s owner=%s lease_epoch=%d->%d attempt=%d->%d",
			id, row.Owner, owned[id].LeaseEpoch, row.LeaseEpoch, owned[id].Attempt, row.Attempt)
	}
	t.Logf("replacement pod %s (uid %s) leased the partitions at a higher epoch and redelivered all %d requests under their original request tokens",
		replacementPod.Name, replacementPod.UID, requestCount)

	if err := releaseEngine(); err != nil {
		t.Fatalf("release recovery engine: %v", err)
	}
	finalBatch, results := waitForBatchStatus(t, batchID, 3*time.Minute, openai.BatchStatusCompleted)
	if finalBatch.RequestCounts.Total != requestCount ||
		finalBatch.RequestCounts.Completed != requestCount ||
		finalBatch.RequestCounts.Failed != 0 {
		t.Errorf("terminal counts = total:%d completed:%d failed:%d, want %d/%d/0",
			finalBatch.RequestCounts.Total,
			finalBatch.RequestCounts.Completed,
			finalBatch.RequestCounts.Failed,
			requestCount, requestCount)
	}
	if results == nil {
		t.Fatal("expected terminal output file")
	}
	if finalBatch.OutputFileID == "" || finalBatch.ErrorFileID != "" {
		t.Fatalf("terminal files = output:%q error:%q, want non-empty output and empty error",
			finalBatch.OutputFileID, finalBatch.ErrorFileID)
	}
	if results.OutputLines != requestCount || results.ErrorLines != 0 {
		t.Fatalf("terminal file lines = output:%d error:%d, want %d/0",
			results.OutputLines, results.ErrorLines, requestCount)
	}
	// One record per custom_id shows no duplicate reached the user; the
	// deleted pod's requests may still have run on the model server.
	assertUniqueRecoveryRecords(t, results.OutputBody, customIDs)

	waitForSQLQueue(t, 30*time.Second, "empty SQL request queue", func(rows map[string]sqlQueuedRequest) bool {
		return len(rows) == 0
	})
	deadline := time.Now().Add(30 * time.Second)
	for depth := sqlResultDepth(t); depth != 0; depth = sqlResultDepth(t) {
		if time.Now().After(deadline) {
			t.Fatalf("SQL results for %s still hold %d rows after %v", gateResultQueue, depth, 30*time.Second)
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Logf("batch %s completed after SQL lease takeover with %d unique output records; request and result rows drained",
		batchID, requestCount)
}

// sqlQueuedRequests reads the gate queue's async_requests rows, keyed by
// request ID. Pending requests in a partition nobody has leased yet come
// back with an empty owner.
func sqlQueuedRequests(t *testing.T) map[string]sqlQueuedRequest {
	t.Helper()
	rows, err := parseSQLQueuedRequests(psqlExec(t, fmt.Sprintf(
		"SELECT r.id, r.request_token, r.dispatch_epoch, r.dispatch_attempt, COALESCE(p.owner, ''), COALESCE(p.epoch, 0), "+
			"COALESCE(p.lease_expires_ms > (extract(epoch FROM clock_timestamp()) * 1000)::bigint, false) "+
			"FROM async_requests r LEFT JOIN async_partitions p ON p.queue = r.queue AND p.partition_id = r.partition_id "+
			"WHERE r.queue = '%s'", gateReqQueue)))
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// parseSQLQueuedRequests parses psql -At rows of id|request_token|
// dispatch_epoch|dispatch_attempt|owner|lease_epoch|lease_live. A second row
// for an ID is an error rather than an overwrite, and errors name the
// request, never its token.
func parseSQLQueuedRequests(out string) (map[string]sqlQueuedRequest, error) {
	rows := make(map[string]sqlQueuedRequest)
	if out == "" {
		return rows, nil
	}
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Split(line, "|")
		id := fields[0]
		if len(fields) != 7 {
			return nil, fmt.Errorf("async_requests row for request %s has %d fields, want 7", id, len(fields))
		}
		if fields[1] == "" {
			return nil, fmt.Errorf("async_requests row for request %s has no request_token", id)
		}
		if _, dup := rows[id]; dup {
			return nil, fmt.Errorf("async_requests holds more than one submission of request %s", id)
		}
		var err error
		parse := func(s string) int64 {
			n, parseErr := strconv.ParseInt(s, 10, 64)
			if parseErr != nil && err == nil {
				err = parseErr
			}
			return n
		}
		row := sqlQueuedRequest{token: fields[1], Owner: fields[4], LeaseLive: fields[6] == "t"}
		row.DispatchEpoch, row.Attempt, row.LeaseEpoch = parse(fields[2]), parse(fields[3]), parse(fields[5])
		if err != nil {
			return nil, fmt.Errorf("parse async_requests row for request %s: %w", id, err)
		}
		rows[id] = row
	}
	return rows, nil
}

// sqlResultDepth counts result rows routed to any Processor's gate result queue.
func sqlResultDepth(t *testing.T) int {
	t.Helper()
	out := psqlExec(t, fmt.Sprintf("SELECT count(*) FROM async_results WHERE route LIKE '%s%%'", gateResultQueue))
	n, err := strconv.Atoi(out)
	if err != nil {
		t.Fatalf("parse async_results count %q: %v", out, err)
	}
	return n
}

func waitForSQLQueue(t *testing.T, timeout time.Duration, description string, ok func(map[string]sqlQueuedRequest) bool) map[string]sqlQueuedRequest {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		rows := sqlQueuedRequests(t)
		if ok(rows) {
			return rows
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s not observed within %v; last rows: %+v", description, timeout, rows)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

func TestParseSQLQueuedRequests(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef"
	row := "req-a|" + token + "|1|1|old-pod-1a2b|1|t"
	for _, tc := range []struct {
		name    string
		out     string
		wantErr bool
	}{
		{"one submission", row, false},
		{"two submissions of one ID", row + "\nreq-a|fedcba9876543210fedcba9876543210|0|0||0|f", true},
		{"missing token", "req-a||1|1|old-pod-1a2b|1|t", true},
		{"short row", "req-a|" + token + "|1", true},
		{"bad epoch", "req-a|" + token + "|x|1|old-pod-1a2b|1|t", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows, err := parseSQLQueuedRequests(tc.out)
			if (err != nil) != tc.wantErr {
				t.Fatalf("parseSQLQueuedRequests() error = %v, wantErr = %t", err, tc.wantErr)
			}
			// The test logs rows with %+v and fails with these errors.
			if msg := fmt.Sprintf("%v %+v", err, rows); strings.Contains(msg, token) {
				t.Fatalf("output contains the request token: %s", msg)
			}
		})
	}
}

func TestRedeliveredTo(t *testing.T) {
	const token = "0123456789abcdef0123456789abcdef"
	replacement := asyncPod{Name: "new-pod"}
	held := sqlQueuedRequest{token: token, DispatchEpoch: 1, Attempt: 1, Owner: "old-pod-1a2b", LeaseEpoch: 1, LeaseLive: true}
	lapsed := held
	lapsed.LeaseLive = false
	redelivered := sqlQueuedRequest{token: token, DispatchEpoch: 2, Attempt: 2, Owner: "new-pod-3c4d", LeaseEpoch: 2, LeaseLive: true}
	resubmitted := redelivered
	resubmitted.token = "fedcba9876543210fedcba9876543210"
	for _, tc := range []struct {
		name     string
		row      sqlQueuedRequest
		wantDone bool
		wantErr  bool
	}{
		{"redelivered under the same token", redelivered, true, false},
		{"lease lapsed, not yet taken over", lapsed, false, false},
		{"same ID under a new token", resubmitted, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done, err := redeliveredTo(map[string]sqlQueuedRequest{"req-a": held},
				map[string]sqlQueuedRequest{"req-a": tc.row}, replacement)
			if done != tc.wantDone || (err != nil) != tc.wantErr {
				t.Fatalf("redeliveredTo() = %t, %v; want %t, error %t", done, err, tc.wantDone, tc.wantErr)
			}
		})
	}
}
