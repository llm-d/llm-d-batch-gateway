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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/openai/openai-go/v3"
	"github.com/openai/openai-go/v3/option"
)

func getEnvOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// envBool reports whether key is set to a true value. A value that does not
// parse fails the test: a typo in a feature flag must not silently turn into
// skipped coverage.
func envBool(t *testing.T, key string) bool {
	t.Helper()

	raw := os.Getenv(key)
	on, err := parseEnvBool(raw)
	if err != nil {
		t.Fatalf("%s = %q, want a boolean", key, raw)
	}
	return on
}

func parseEnvBool(v string) (bool, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return false, nil
	}
	return strconv.ParseBool(v)
}

// skipUnlessDeployed skips the test when the deploy did not request the feature
// (envKey unset or false), and fails it when the feature was requested but
// detect could not confirm it. A config read that fails is not evidence that
// the feature is off: treating it as one lets a CI leg report success without
// running any of its tests.
func skipUnlessDeployed(t *testing.T, envKey string, detect func(*testing.T) (bool, error)) {
	t.Helper()

	requested := envBool(t, envKey)
	deployed, err := detect(t)
	skipReason, failReason := deploymentVerdict(envKey, requested, deployed, err)
	if failReason != "" {
		t.Fatal(failReason)
	}
	if skipReason != "" {
		t.Skip(skipReason)
	}
}

// deploymentVerdict maps a feature request and its detection result to what the
// calling test must do. Both reasons empty means the test should run.
func deploymentVerdict(envKey string, requested, deployed bool, err error) (skipReason, failReason string) {
	switch {
	case err == nil && deployed:
		return "", ""
	case !requested && err != nil:
		return fmt.Sprintf("skipping: %s is not set, and detection failed: %v", envKey, err), ""
	case !requested:
		return fmt.Sprintf("skipping: %s is not set", envKey), ""
	case err != nil:
		return "", fmt.Sprintf("%s is set but the processor config could not be read: %v", envKey, err)
	default:
		return "", fmt.Sprintf("%s is set but the deployed processor does not provide it", envKey)
	}
}

func TestDeploymentVerdict(t *testing.T) {
	errDetect := fmt.Errorf("kubectl failed")
	tests := []struct {
		name      string
		requested bool
		deployed  bool
		err       error
		wantSkip  bool
		wantFail  bool
	}{
		{name: "deployed", requested: true, deployed: true},
		{name: "not requested and deployed", requested: false, deployed: true},
		{name: "not requested and not deployed", requested: false, wantSkip: true},
		{name: "not requested and detection failed", requested: false, err: errDetect, wantSkip: true},
		{name: "requested and not deployed", requested: true, wantFail: true},
		{name: "requested and detection failed", requested: true, err: errDetect, wantFail: true},
		// The error wins over a deployed result, which no detector returns today.
		{name: "requested, deployed and detection failed", requested: true, deployed: true, err: errDetect, wantFail: true},
		{name: "not requested, deployed and detection failed", requested: false, deployed: true, err: errDetect, wantSkip: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			skipReason, failReason := deploymentVerdict("ENABLE_X", tt.requested, tt.deployed, tt.err)
			if got := skipReason != ""; got != tt.wantSkip {
				t.Fatalf("skipReason = %q, want skip = %v", skipReason, tt.wantSkip)
			}
			if got := failReason != ""; got != tt.wantFail {
				t.Fatalf("failReason = %q, want fail = %v", failReason, tt.wantFail)
			}
			if skipReason != "" && failReason != "" {
				t.Fatal("got both a skip and a fail reason")
			}
		})
	}
}

func TestParseEnvBool(t *testing.T) {
	tests := []struct {
		name    string
		in      string
		want    bool
		wantErr bool
	}{
		{name: "unset", in: "", want: false},
		{name: "true", in: "true", want: true},
		{name: "padded", in: " true ", want: true},
		{name: "false", in: "false", want: false},
		{name: "garbage", in: "yes-please", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseEnvBool(tt.in)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseEnvBool(%q) error = %v, wantErr = %v", tt.in, err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("parseEnvBool(%q) = %v, want %v", tt.in, got, tt.want)
			}
		})
	}
}

// detectDBClientType queries the Helm release for the configured DB client type.
// Falls back to "postgresql" if the value cannot be detected.
func detectDBClientType(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("helm", "get", "values", testHelmRelease,
		"-n", testNamespace, "-o", "json",
	).CombinedOutput()
	if err != nil {
		t.Logf("helm get values failed, defaulting to postgresql: %v", err)
		return "postgresql"
	}
	var vals struct {
		Global struct {
			DBClient struct {
				Type string `json:"type"`
			} `json:"dbClient"`
		} `json:"global"`
	}
	if err := json.Unmarshal(out, &vals); err != nil || vals.Global.DBClient.Type == "" {
		return "postgresql"
	}
	return vals.Global.DBClient.Type
}

// detectExchangeClientType checks the chart installed for the Redis/Valkey
// Helm release and returns "valkey" if the chart name starts with "valkey",
// otherwise "redis".
func detectExchangeClientType(t *testing.T) string {
	t.Helper()
	out, err := exec.Command("helm", "get", "metadata", testRedisRelease,
		"-n", testNamespace, "-o", "json",
	).CombinedOutput()
	if err != nil {
		t.Logf("helm get metadata %s failed, defaulting to redis: %v", testRedisRelease, err)
		return "redis"
	}
	var meta struct {
		Chart string `json:"chart"`
	}
	if err := json.Unmarshal(out, &meta); err != nil {
		t.Logf("failed to parse helm metadata, defaulting to redis: %v", err)
		return "redis"
	}
	if strings.HasPrefix(meta.Chart, "valkey") {
		return "valkey"
	}
	return "redis"
}

// ── Client helpers ───────────────────────────────────────────────────────

func newClient() *openai.Client {
	return newClientForTenant(testTenantID)
}

func newClientForTenant(tenant string) *openai.Client {
	c := openai.NewClient(
		option.WithBaseURL(testApiserverURL+"/v1/"),
		option.WithAPIKey(testAPIKey),
		option.WithHeader(testTenantHeader, tenant),
		option.WithHTTPClient(testHTTPClient),
	)
	return &c
}

// ── File helpers ─────────────────────────────────────────────────────────

func mustCreateFile(t *testing.T, filename, content string) string {
	return mustCreateFileWithClient(t, newClient(), filename, content)
}

func mustCreateFileWithClient(t *testing.T, client *openai.Client, filename, content string) string {
	t.Helper()

	file, err := client.Files.New(context.Background(),
		openai.FileNewParams{
			File:    openai.File(strings.NewReader(content), filename, "application/jsonl"),
			Purpose: openai.FilePurposeBatch,
		})
	if err != nil {
		t.Fatalf("create file failed: %v", err)
	}
	if file.ID == "" {
		t.Fatal("create file response has empty ID")
	}
	if file.Filename != filename {
		t.Errorf("expected filename %q, got %q", filename, file.Filename)
	}
	if file.Purpose != openai.FileObjectPurposeBatch {
		t.Errorf("expected purpose %q, got %q", openai.FileObjectPurposeBatch, file.Purpose)
	}
	return file.ID
}

func mustCreateUniqueFileWithClient(t *testing.T, client *openai.Client, filename, content string) string {
	// Add unique suffix to prevent conflicts when running tests multiple times
	uniqueFilename := fmt.Sprintf("%s-%d.jsonl",
		strings.TrimSuffix(filename, ".jsonl"),
		time.Now().UnixNano())

	return mustCreateFileWithClient(t, client, uniqueFilename, content)
}

// ── Batch helpers ────────────────────────────────────────────────────────

func mustCreateBatch(t *testing.T, fileID string, opts ...option.RequestOption) string {
	t.Helper()

	batch, err := newClient().Batches.New(context.Background(),
		openai.BatchNewParams{
			InputFileID:      fileID,
			Endpoint:         openai.BatchNewParamsEndpointV1ChatCompletions,
			CompletionWindow: openai.BatchNewParamsCompletionWindow24h,
			Metadata:         testBatchMetadata,
		},
		opts...,
	)
	if err != nil {
		t.Fatalf("create batch failed: %v", err)
	}
	if batch.ID == "" {
		t.Fatal("create batch response has empty ID")
	}
	if batch.InputFileID != fileID {
		t.Errorf("expected input_file_id %q, got %q", fileID, batch.InputFileID)
	}
	if batch.Endpoint != "/v1/chat/completions" {
		t.Errorf("expected endpoint %q, got %q", "/v1/chat/completions", batch.Endpoint)
	}
	if batch.CompletionWindow != "24h" {
		t.Errorf("expected completion_window %q, got %q", "24h", batch.CompletionWindow)
	}
	for k, wantV := range testBatchMetadata {
		if gotV, ok := batch.Metadata[k]; !ok {
			t.Errorf("metadata key %q missing from create response", k)
		} else if gotV != wantV {
			t.Errorf("metadata[%q] = %q, want %q", k, gotV, wantV)
		}
	}
	return batch.ID
}

// createBatchRaw calls the batch creation API and returns the response or error
// without fataling. Used by validation tests that expect errors.
func createBatchRaw(client *openai.Client, params openai.BatchNewParams) (*openai.Batch, error) {
	return client.Batches.New(context.Background(), params)
}

// terminalBatchStatuses are statuses that a batch cannot transition out of.
var terminalBatchStatuses = map[openai.BatchStatus]bool{
	openai.BatchStatusCompleted: true,
	openai.BatchStatusFailed:    true,
	openai.BatchStatusExpired:   true,
	openai.BatchStatusCancelled: true,
}

// waitForBatchStatus polls a batch by ID until its status is one of the
// target statuses, then validates the terminal batch fields and result
// files. It fatals if the batch reaches a terminal state that is not one
// of the targets, or if the timeout (or test deadline) is exceeded. It
// calls t.Fatalf on failure, so it must only be called from the test
// goroutine; goroutines must use waitForBatchStatusErr instead.
func waitForBatchStatus(t *testing.T, batchID string, timeout time.Duration, targets ...openai.BatchStatus) (*openai.Batch, *batchResults) {
	t.Helper()

	b, res, err := waitForBatchStatusErr(t, batchID, timeout, targets...)
	if err != nil {
		t.Fatal(err)
	}
	return b, res
}

// waitForBatchStatusErr is the error-returning core of waitForBatchStatus:
// the same polling and validation, but failures are returned instead of
// passed to t.Fatalf, so it is safe to call from non-test goroutines.
// (t.Fatalf only terminates the calling goroutine, which would leave the
// caller's result slot empty and crash the test binary on a nil batch.)
func waitForBatchStatusErr(t *testing.T, batchID string, timeout time.Duration, targets ...openai.BatchStatus) (*openai.Batch, *batchResults, error) {
	t.Helper()

	client := newClient()

	targetSet := make(map[openai.BatchStatus]bool, len(targets))
	for _, s := range targets {
		targetSet[s] = true
	}

	const pollInterval = 2 * time.Second

	var lastBatch *openai.Batch
	deadline := time.Now().Add(timeout)
	if d, ok := t.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-5 * time.Second)
	}
	for time.Now().Before(deadline) {
		b, err := client.Batches.Get(context.Background(), batchID)
		if err != nil {
			return nil, nil, fmt.Errorf("retrieve batch %s failed: %w", batchID, err)
		}
		lastBatch = b

		t.Logf("batch %s status: %s (completed=%d, failed=%d)",
			batchID, b.Status,
			b.RequestCounts.Completed, b.RequestCounts.Failed)

		if terminalBatchStatuses[b.Status] {
			if !targetSet[b.Status] {
				return nil, nil, fmt.Errorf("batch %s reached terminal status %q, will never become %v",
					batchID, b.Status, targets)
			}
			res, err := fetchBatchResultsE(t, b)
			if err != nil {
				return nil, nil, err
			}
			// Everything below only reports failures with t.Errorf/t.Logf
			// (all downloads went through fetchBatchResultsE above), which is
			// safe from non-test goroutines: no t.Fatalf may run on this path.
			validateTerminalBatch(t, b)
			validateBatchResults(t, b, res)
			return b, &res, nil
		}
		if targetSet[b.Status] {
			return b, nil, nil
		}
		time.Sleep(pollInterval)
	}

	// The loop above never runs if the deadline was already past (it is capped
	// at t.Deadline()-5s, which a test entered late in the `go test` timeout can
	// overshoot), so lastBatch may still be nil. Report that instead of
	// dereferencing it, which would panic and abort the whole test binary.
	lastStatus := "<none>"
	if lastBatch != nil {
		lastStatus = string(lastBatch.Status)
	}
	return nil, nil, fmt.Errorf("batch %s did not reach status %v within %v (last status: %q)",
		batchID, targets, timeout, lastStatus)
}

// waitForTerminalBatch polls a batch until it reaches any terminal status and
// validates the terminal batch fields. Unlike waitForBatchStatus, it does not
// validate result files because some tests intentionally produce non-200 output
// lines. Callers must check the returned status.
func waitForTerminalBatch(t *testing.T, batchID string, timeout time.Duration) *openai.Batch {
	t.Helper()

	client := newClient()
	deadline := time.Now().Add(timeout)
	if d, ok := t.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-5 * time.Second)
	}

	for time.Now().Before(deadline) {
		b, err := client.Batches.Get(context.Background(), batchID)
		if err != nil {
			t.Fatalf("retrieve batch failed: %v", err)
		}
		t.Logf("batch %s status: %s (completed=%d, failed=%d)",
			batchID, b.Status, b.RequestCounts.Completed, b.RequestCounts.Failed)

		if terminalBatchStatuses[b.Status] {
			validateTerminalBatch(t, b)
			return b
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("batch %s did not reach terminal status within %v", batchID, timeout)
	return nil
}

// waitForCompletedRequests polls a batch until at least minCompleted requests
// have completed. This is used instead of a fixed sleep to make tests
// deterministic regardless of request-path latency.
func waitForCompletedRequests(t *testing.T, batchID string, minCompleted int64, timeout time.Duration) {
	t.Helper()

	client := newClient()
	const pollInterval = 500 * time.Millisecond

	deadline := time.Now().Add(timeout)
	if d, ok := t.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-5 * time.Second)
	}
	for time.Now().Before(deadline) {
		b, err := client.Batches.Get(context.Background(), batchID)
		if err != nil {
			t.Fatalf("retrieve batch failed: %v", err)
		}
		if b.RequestCounts.Completed >= minCompleted {
			t.Logf("batch %s has %d completed request(s), proceeding", batchID, b.RequestCounts.Completed)
			return
		}
		if terminalBatchStatuses[b.Status] {
			t.Fatalf("batch %s reached terminal status %q with only %d completed (need %d)",
				batchID, b.Status, b.RequestCounts.Completed, minCompleted)
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("batch %s did not reach %d completed requests within %v", batchID, minCompleted, timeout)
}

// waitForPartialCompletedRequests waits until a nonzero proper subset of a
// batch's requests has completed, so disruption tests do not rely on timing.
func waitForPartialCompletedRequests(t *testing.T, batchID string, total int64, timeout time.Duration) {
	t.Helper()

	client := newClient()
	const pollInterval = 500 * time.Millisecond

	deadline := time.Now().Add(timeout)
	if d, ok := t.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-5 * time.Second)
	}
	for time.Now().Before(deadline) {
		batch, err := client.Batches.Get(context.Background(), batchID)
		if err != nil {
			t.Fatalf("retrieve batch failed: %v", err)
		}
		if batch.RequestCounts.Completed > 0 && batch.RequestCounts.Completed < total {
			t.Logf("batch %s has a partial completed set: %d of %d", batchID, batch.RequestCounts.Completed, total)
			return
		}
		if terminalBatchStatuses[batch.Status] {
			t.Fatalf("batch %s reached terminal status %q before a partial completed set (completed=%d total=%d)",
				batchID, batch.Status, batch.RequestCounts.Completed, total)
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("batch %s did not reach a partial completed set within %v", batchID, timeout)
}

// waitForIngestionFailure polls a batch until it reaches "failed" status.
// Unlike waitForBatchStatus, it skips validateBatchResults (which rejects
// Total==0 for non-cancelled batches) and result-file fetching, since
// ingestion failures legitimately have Total==0 and no output files.
func waitForIngestionFailure(t *testing.T, batchID string, timeout time.Duration) *openai.Batch {
	t.Helper()

	client := newClient()
	deadline := time.Now().Add(timeout)
	if d, ok := t.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-5 * time.Second)
	}

	for time.Now().Before(deadline) {
		b, err := client.Batches.Get(context.Background(), batchID)
		if err != nil {
			t.Fatalf("retrieve batch failed: %v", err)
		}
		t.Logf("batch %s status: %s", batchID, b.Status)

		if b.Status == openai.BatchStatusFailed {
			return b
		}
		if terminalBatchStatuses[b.Status] {
			t.Fatalf("batch %s reached terminal status %q instead of failed", batchID, b.Status)
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("batch %s did not reach failed within %v", batchID, timeout)
	return nil
}

// assertInputLineError checks that a batch that failed ingestion reports the
// input line and the field at fault in its errors list.
func assertInputLineError(t *testing.T, batch *openai.Batch, wantLine int64, wantParam string) {
	t.Helper()
	if len(batch.Errors.Data) != 1 {
		t.Fatalf("batch %s: errors.data has %d entries, want 1 (errors: %s)", batch.ID, len(batch.Errors.Data), batch.Errors.RawJSON())
	}
	got := batch.Errors.Data[0]
	if got.Line != wantLine {
		t.Errorf("batch %s: errors.data[0].line = %d, want %d", batch.ID, got.Line, wantLine)
	}
	if got.Param != wantParam {
		t.Errorf("batch %s: errors.data[0].param = %q, want %q", batch.ID, got.Param, wantParam)
	}
	if got.Code == "" || got.Message == "" {
		t.Errorf("batch %s: errors.data[0] has an empty code or message: %s", batch.ID, got.RawJSON())
	}
}

// waitForOrphanTerminal polls a batch until it reaches the specified terminal
// status. Unlike waitForBatchStatus, it skips validateTerminalBatch and
// validateBatchResults because the reconciler's state transition preserves
// whatever request counts existed at crash time (Completed+Failed != Total)
// and does not upload output/error files.
func waitForOrphanTerminal(t *testing.T, batchID string, timeout time.Duration, target openai.BatchStatus) *openai.Batch {
	t.Helper()

	client := newClient()
	deadline := time.Now().Add(timeout)
	if d, ok := t.Deadline(); ok && d.Before(deadline) {
		deadline = d.Add(-5 * time.Second)
	}

	for time.Now().Before(deadline) {
		b, err := client.Batches.Get(context.Background(), batchID)
		if err != nil {
			t.Fatalf("retrieve batch failed: %v", err)
		}
		t.Logf("batch %s status: %s (completed=%d, failed=%d, total=%d)",
			batchID, b.Status,
			b.RequestCounts.Completed, b.RequestCounts.Failed, b.RequestCounts.Total)

		if b.Status == target {
			return b
		}
		if terminalBatchStatuses[b.Status] {
			t.Fatalf("batch %s reached terminal status %q instead of %q", batchID, b.Status, target)
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("batch %s did not reach %q within %v", batchID, target, timeout)
	return nil
}

// ── Batch validation ─────────────────────────────────────────────────────

// validateTerminalBatch checks invariants that must hold for any batch in a terminal state:
// request counts, created_at, and status-specific timestamps.
func validateTerminalBatch(t *testing.T, b *openai.Batch) {
	t.Helper()

	if b.RequestCounts.Completed+b.RequestCounts.Failed != b.RequestCounts.Total {
		t.Errorf("batch %s: Completed(%d) + Failed(%d) != Total(%d)",
			b.ID, b.RequestCounts.Completed, b.RequestCounts.Failed, b.RequestCounts.Total)
	}
	if b.CreatedAt == 0 {
		t.Errorf("batch %s: created_at should be > 0", b.ID)
	}

	switch b.Status {
	case openai.BatchStatusCompleted:
		if b.CompletedAt == 0 {
			t.Errorf("batch %s: completed_at should be > 0", b.ID)
		}
		if b.CompletedAt < b.CreatedAt {
			t.Errorf("batch %s: completed_at (%d) < created_at (%d)", b.ID, b.CompletedAt, b.CreatedAt)
		}
		if b.InProgressAt != 0 && b.InProgressAt < b.CreatedAt {
			t.Errorf("batch %s: in_progress_at (%d) < created_at (%d)", b.ID, b.InProgressAt, b.CreatedAt)
		}
		if b.InProgressAt != 0 && b.CompletedAt < b.InProgressAt {
			t.Errorf("batch %s: completed_at (%d) < in_progress_at (%d)", b.ID, b.CompletedAt, b.InProgressAt)
		}

	case openai.BatchStatusCancelled:
		if b.CancelledAt == 0 {
			t.Errorf("batch %s: cancelled_at should be > 0", b.ID)
		}
		if b.CancelledAt < b.CreatedAt {
			t.Errorf("batch %s: cancelled_at (%d) < created_at (%d)", b.ID, b.CancelledAt, b.CreatedAt)
		}
		if b.CancellingAt != 0 && b.CancellingAt < b.CreatedAt {
			t.Errorf("batch %s: cancelling_at (%d) < created_at (%d)", b.ID, b.CancellingAt, b.CreatedAt)
		}
		if b.CancellingAt != 0 && b.CancelledAt < b.CancellingAt {
			t.Errorf("batch %s: cancelled_at (%d) < cancelling_at (%d)", b.ID, b.CancelledAt, b.CancellingAt)
		}
		if b.InProgressAt != 0 && b.RequestCounts.Failed == 0 {
			t.Errorf("batch %s: expected failed count > 0 for cancelled batch that was in progress", b.ID)
		}

	case openai.BatchStatusFailed:
		if b.FailedAt == 0 {
			t.Errorf("batch %s: failed_at should be > 0", b.ID)
		}
		if b.FailedAt < b.CreatedAt {
			t.Errorf("batch %s: failed_at (%d) < created_at (%d)", b.ID, b.FailedAt, b.CreatedAt)
		}

	case openai.BatchStatusExpired:
		if b.ExpiredAt == 0 {
			t.Errorf("batch %s: expired_at should be > 0", b.ID)
		}
		if b.ExpiredAt < b.CreatedAt {
			t.Errorf("batch %s: expired_at (%d) < created_at (%d)", b.ID, b.ExpiredAt, b.CreatedAt)
		}
	}
}

// batchResults holds downloaded input/output/error file bodies and derived
// line counts. The input file is fetched alongside the output and error
// files so that every download failure surfaces as an error from
// fetchBatchResultsE instead of a t.Fatalf inside a validator, which would
// not be goroutine-safe.
type batchResults struct {
	InputLines  int
	OutputLines int
	ErrorLines  int
	InputBody   string
	OutputBody  string
	ErrorBody   string
}

// batchResultLine represents a single line in the batch output or error JSONL file.
type batchResultLine struct {
	ID       string `json:"id"`
	CustomID string `json:"custom_id"`
	Response *struct {
		StatusCode int            `json:"status_code"`
		RequestID  string         `json:"request_id"`
		Body       map[string]any `json:"body"`
	} `json:"response"`
	Error *struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"error"`
}

// fetchBatchResults downloads a batch's input, output, and error files,
// verifies the output/error Content-Disposition headers, and returns their
// contents with line counts. It calls t.Fatalf on download failure, so it
// must only be called from the test goroutine; goroutines must use
// fetchBatchResultsE instead.
func fetchBatchResults(t *testing.T, batch *openai.Batch) batchResults {
	t.Helper()

	res, err := fetchBatchResultsE(t, batch)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// fetchBatchResultsE is the error-returning core of fetchBatchResults, safe
// to call from non-test goroutines: every failure is returned, never passed
// to t.Fatalf.
func fetchBatchResultsE(t *testing.T, batch *openai.Batch) (batchResults, error) {
	t.Helper()

	var result batchResults
	client := newClient()

	if batch.InputFileID != "" {
		resp, err := client.Files.Content(context.Background(), batch.InputFileID)
		if err != nil {
			return result, fmt.Errorf("download input file for batch %s failed: %w", batch.ID, err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		result.InputBody = strings.TrimSpace(string(body))
		if result.InputBody != "" {
			result.InputLines = len(strings.Split(result.InputBody, "\n"))
		}
	}

	if batch.OutputFileID != "" {
		resp, err := client.Files.Content(context.Background(), batch.OutputFileID)
		if err != nil {
			return result, fmt.Errorf("download output file for batch %s failed: %w", batch.ID, err)
		}
		wantCD := fmt.Sprintf(`attachment; filename=%q`, fmt.Sprintf("batch_output_%s.jsonl", batch.ID))
		if cd := resp.Header.Get("Content-Disposition"); cd != wantCD {
			t.Errorf("output file Content-Disposition mismatch\ngot:  %s\nwant: %s", cd, wantCD)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		result.OutputBody = strings.TrimSpace(string(body))
		if result.OutputBody != "" {
			result.OutputLines = len(strings.Split(result.OutputBody, "\n"))
		}
	}

	if batch.ErrorFileID != "" {
		resp, err := client.Files.Content(context.Background(), batch.ErrorFileID)
		if err != nil {
			return result, fmt.Errorf("download error file for batch %s failed: %w", batch.ID, err)
		}
		wantCD := fmt.Sprintf(`attachment; filename=%q`, fmt.Sprintf("batch_error_%s.jsonl", batch.ID))
		if cd := resp.Header.Get("Content-Disposition"); cd != wantCD {
			t.Errorf("error file Content-Disposition mismatch\ngot:  %s\nwant: %s", cd, wantCD)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		result.ErrorBody = strings.TrimSpace(string(body))
		if result.ErrorBody != "" {
			result.ErrorLines = len(strings.Split(result.ErrorBody, "\n"))
		}
	}

	t.Logf("file lines: input=%d, output=%d, error=%d (batch total=%d)",
		result.InputLines, result.OutputLines, result.ErrorLines, batch.RequestCounts.Total)

	return result, nil
}

// validateBatchResults checks all universal invariants on the batch results
// (which must include the input file body, fetched by fetchBatchResultsE):
//   - input lines == Total, output lines == Completed, error lines == Failed
//   - every non-empty input custom_id appears in either the output or error file
//   - output lines have valid response structure (status_code=200, choices, model)
//   - error lines have valid error structure (non-empty code and message)
//   - no duplicate custom_ids within output or error files
//
// It only reports failures with t.Errorf/t.Logf, so it is safe to call from
// non-test goroutines.
func validateBatchResults(t *testing.T, batch *openai.Batch, result batchResults) {
	t.Helper()

	if batch.RequestCounts.Total == 0 {
		// Only batch cancelled before the processor parsed the input file can legitimately have Total==0.
		if batch.Status != openai.BatchStatusCancelled {
			t.Errorf("batch %s: Total==0 but status is %q (only cancelled batches can have zero requests)",
				batch.ID, batch.Status)
		}
		return
	}

	// --- Validate output file ---
	outputCustomIDs := make(map[string]bool)
	for i, line := range strings.Split(result.OutputBody, "\n") {
		line = strings.TrimSpace(line)
		t.Logf("output line %d: %s", i+1, line)

		if line == "" {
			continue
		}

		var out batchResultLine
		if err := json.Unmarshal([]byte(line), &out); err != nil {
			t.Errorf("output line %d: invalid JSON: %v", i+1, err)
			continue
		}
		if out.ID == "" {
			t.Errorf("output line %d: missing id", i+1)
		}
		if out.CustomID == "" {
			t.Errorf("output line %d: missing custom_id", i+1)
			continue
		}
		if outputCustomIDs[out.CustomID] {
			t.Errorf("output line %d: duplicate custom_id %q", i+1, out.CustomID)
		}
		outputCustomIDs[out.CustomID] = true

		if out.Response == nil {
			t.Errorf("output line %d (custom_id=%s): response is null", i+1, out.CustomID)
			continue
		}
		if out.Response.StatusCode != 200 {
			t.Errorf("output line %d (custom_id=%s): status_code = %d, want 200",
				i+1, out.CustomID, out.Response.StatusCode)
		}
		if _, ok := out.Response.Body["choices"]; !ok {
			t.Errorf("output line %d (custom_id=%s): response body missing 'choices'", i+1, out.CustomID)
		}
		if _, ok := out.Response.Body["model"]; !ok {
			t.Errorf("output line %d (custom_id=%s): response body missing 'model'", i+1, out.CustomID)
		}
		if usage, ok := out.Response.Body["usage"]; !ok {
			t.Errorf("output line %d (custom_id=%s): response body missing 'usage'", i+1, out.CustomID)
		} else if usageMap, ok := usage.(map[string]any); !ok {
			t.Errorf("output line %d (custom_id=%s): usage is not an object", i+1, out.CustomID)
		} else {
			for _, key := range []string{"prompt_tokens", "completion_tokens", "total_tokens"} {
				if _, ok := usageMap[key]; !ok {
					t.Errorf("output line %d (custom_id=%s): usage missing '%s'", i+1, out.CustomID, key)
				}
			}
		}
	}

	// --- Validate error file ---
	errorCustomIDs := make(map[string]bool)
	for i, line := range strings.Split(result.ErrorBody, "\n") {
		line = strings.TrimSpace(line)
		t.Logf("error line %d: %s", i+1, line)

		if line == "" {
			continue
		}

		var out batchResultLine
		if err := json.Unmarshal([]byte(line), &out); err != nil {
			t.Errorf("error line %d: invalid JSON: %v", i+1, err)
			continue
		}
		if out.CustomID == "" {
			t.Errorf("error line %d: missing custom_id", i+1)
			continue
		}
		if errorCustomIDs[out.CustomID] {
			t.Errorf("error line %d: duplicate custom_id %q", i+1, out.CustomID)
		}
		errorCustomIDs[out.CustomID] = true

		if out.Error == nil {
			t.Errorf("error line %d (custom_id=%s): error is null", i+1, out.CustomID)
		} else {
			if out.Error.Code == "" {
				t.Errorf("error line %d (custom_id=%s): error code is empty", i+1, out.CustomID)
			}
			if out.Error.Message == "" {
				t.Errorf("error line %d (custom_id=%s): error message is empty", i+1, out.CustomID)
			}
		}
	}

	// --- Validate input file custom_id coverage ---
	// The input file was already downloaded by fetchBatchResultsE; a download
	// failure there is a fetch error, not a validation failure, so this
	// function stays free of t.Fatalf and remains goroutine-safe.
	inputLines := result.InputLines
	if int64(inputLines) != batch.RequestCounts.Total {
		t.Errorf("input lines (%d) != batch total (%d)", inputLines, batch.RequestCounts.Total)
	}
	for i, line := range strings.Split(result.InputBody, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var req struct {
			CustomID string `json:"custom_id"`
		}
		if err := json.Unmarshal([]byte(line), &req); err != nil {
			t.Errorf("input line %d: invalid JSON: %v", i+1, err)
			continue
		}
		if req.CustomID != "" && !outputCustomIDs[req.CustomID] && !errorCustomIDs[req.CustomID] {
			t.Errorf("input custom_id %q not found in output or error file", req.CustomID)
		}
	}

	// --- Line count invariants ---
	total := result.OutputLines + result.ErrorLines
	if int64(total) != batch.RequestCounts.Total {
		t.Errorf("output lines (%d) + error lines (%d) = %d, but total requests = %d",
			result.OutputLines, result.ErrorLines, total, batch.RequestCounts.Total)
	}
	if result.OutputLines != int(batch.RequestCounts.Completed) {
		t.Errorf("output lines (%d) != completed count (%d)",
			result.OutputLines, batch.RequestCounts.Completed)
	}
	if result.ErrorLines != int(batch.RequestCounts.Failed) {
		t.Errorf("error lines (%d) != failed count (%d)",
			result.ErrorLines, batch.RequestCounts.Failed)
	}
}

// ── Shared E2E curl pod ─────────────────────────────────────────────────

const e2eCurlPod = "batch-gateway-e2e-curl"

func ensureE2ECurlPod(t *testing.T) {
	t.Helper()

	// One query returns "<phase> <run-id>"; both are empty if the pod is absent.
	out, err := exec.Command("kubectl", "get", "pod",
		e2eCurlPod,
		"-n", testNamespace,
		"--ignore-not-found",
		"-o", `jsonpath={.status.phase} {.metadata.labels.e2e_run_id}`,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("failed to read e2e curl pod: %v\n%s", err, out)
	}
	phase, podRunID, _ := strings.Cut(strings.TrimSpace(string(out)), " ")
	if (phase != "Running" && phase != "Pending") || podRunID != testRunID {
		// Recreating a pod from another run reaps loops it orphaned.
		out, deleteErr := exec.Command("kubectl", "delete", "pod",
			e2eCurlPod,
			"-n", testNamespace,
			"--ignore-not-found",
			"--timeout=90s",
		).CombinedOutput()
		if deleteErr != nil {
			t.Fatalf("failed to delete e2e curl pod from a previous run: %v\n%s", deleteErr, out)
		}
		createE2ECurlPod(t)
	}

	waitOut, err := exec.Command("kubectl", "wait",
		"--for=condition=Ready",
		fmt.Sprintf("pod/%s", e2eCurlPod),
		"-n", testNamespace,
		"--timeout=90s",
	).CombinedOutput()
	if err != nil {
		t.Fatalf("failed to wait for e2e curl pod: %v\n%s", err, waitOut)
	}
}

func createE2ECurlPod(t *testing.T) {
	t.Helper()

	// Numeric uid: runAsNonRoot can't verify a symbolic image USER on containerd.
	manifest := fmt.Sprintf(`apiVersion: v1
kind: Pod
metadata:
  name: %s
  namespace: %s
  labels:
    e2e_run_id: "%s"
spec:
  restartPolicy: Never
  securityContext:
    runAsNonRoot: true
    seccompProfile:
      type: RuntimeDefault
  containers:
  - name: curl
    image: %s
    command: ["sleep", "infinity"]
    securityContext:
      runAsUser: 100
      allowPrivilegeEscalation: false
      capabilities:
        drop:
        - ALL
`, e2eCurlPod, testNamespace, testRunID, testCurlImage)

	cmd := exec.Command("kubectl", "create", "-f", "-")
	cmd.Stdin = strings.NewReader(manifest)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("failed to create e2e curl pod: %v\n%s", err, out)
	}
}

func deleteE2ECurlPod(t *testing.T) {
	t.Helper()

	out, err := exec.Command("kubectl", "delete", "pod",
		e2eCurlPod,
		"-n", testNamespace,
		"--ignore-not-found",
	).CombinedOutput()
	if err != nil {
		t.Errorf("cleanup: failed to delete e2e curl pod: %v\n%s", err, out)
	}
}

// ── Simulator control API helpers ────────────────────────────────────────

type simStats struct {
	RequestsReceived  int64 `json:"requests_received"`
	RequestsCompleted int64 `json:"requests_completed"`
	RequestsFailed    int64 `json:"requests_failed"`
	RequestsAborted   int64 `json:"requests_aborted"`
	Running           int64 `json:"running"`
	Waiting           int64 `json:"waiting"`
}

func getSimStats(t *testing.T, simService string) simStats {
	t.Helper()

	ensureE2ECurlPod(t)

	url := fmt.Sprintf("http://%s.%s.svc.cluster.local:%s/stats", simService, testNamespace, testSimControlPort)
	out, err := exec.Command("kubectl", "exec",
		"-n", testNamespace,
		e2eCurlPod,
		"--",
		"curl", "-sS", "--fail", "--max-time", "10",
		url,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("GET %s failed: %v\n%s", url, err, out)
	}

	var stats simStats
	if err := json.Unmarshal(out, &stats); err != nil {
		t.Fatalf("decode %s response: %v\n%s", url, err, out)
	}
	return stats
}

// tryPatchEngineConfig sends a PATCH to the vllm-vcr control API of the given
// simulator service via a curl pod running in the cluster. body is a JSON
// object of config fields (see the vllm-vcr "Runtime control API" docs); the
// change applies to the next request the engine admits, no restart needed. It
// returns an error so cleanup paths can log instead of failing the test.
func tryPatchEngineConfig(t *testing.T, simService string, body string) error {
	t.Helper()

	ensureE2ECurlPod(t)

	url := fmt.Sprintf("http://%s.%s.svc.cluster.local:%s/config", simService, testNamespace, testSimControlPort)
	out, err := exec.Command("kubectl", "exec",
		"-n", testNamespace,
		e2eCurlPod,
		"--",
		"curl", "-sS", "-X", "PATCH",
		"-H", "Content-Type: application/json",
		"-d", body,
		"--fail", "--max-time", "10",
		url,
	).CombinedOutput()
	if err != nil {
		return fmt.Errorf("PATCH %s failed: %w\n%s", url, err, out)
	}
	t.Logf("PATCH %s: %s", url, strings.TrimSpace(string(out)))
	return nil
}

// patchEngineConfig is tryPatchEngineConfig that fails the test on error.
func patchEngineConfig(t *testing.T, simService string, body string) {
	t.Helper()

	if err := tryPatchEngineConfig(t, simService, body); err != nil {
		t.Fatal(err)
	}
}

// ── Generic helpers ──────────────────────────────────────────────────────

// shQuote wraps s in single quotes for safe interpolation into a /bin/sh
// script, escaping any single quotes it contains.
func shQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// assertSliceEqual verifies that want and got contain the same elements
// (order-independent, no duplicates allowed in got).
func assertSliceEqual(t *testing.T, want, got []string) {
	t.Helper()

	seen := make(map[string]bool, len(got))
	for _, v := range got {
		if seen[v] {
			t.Errorf("duplicate element: %s", v)
		}
		seen[v] = true
	}
	for _, v := range want {
		if !seen[v] {
			t.Errorf("missing element: %s", v)
		}
	}
	if len(got) != len(want) {
		t.Errorf("length mismatch: got %d, want %d", len(got), len(want))
	}
}

// isUnreachable reports whether err is a failure to open a connection: a
// refused connection, a DNS failure or a dial timeout. Errors from a server
// that was reached, such as an authentication failure, return false.
func isUnreachable(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

func waitForReady(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		resp, err := http.Get(url + "/ready")
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		if time.Now().After(deadline) {
			if err != nil {
				t.Fatalf("not ready after %v: %v (%s)", timeout, err, url)
			}
			t.Fatalf("not ready after %v (status %d) (%s)", timeout, resp.StatusCode, url)
		}
		time.Sleep(time.Second)
	}
}

// waitForServerUp polls the API server until any HTTP response is received,
// proving the server is running. Uses testHTTPClient for TLS support.
// This works from both inside and outside the cluster since testApiserverURL
// is externally reachable.
func waitForServerUp(t *testing.T, baseURL string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		resp, err := testHTTPClient.Get(baseURL)
		if err == nil {
			resp.Body.Close()
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("server not reachable after %v: %v (%s)", timeout, err, baseURL)
		}
		time.Sleep(time.Second)
	}
}

// skipIf registers a subtest that is skipped with the given reason when cond is true.
func skipIf(t *testing.T, cond bool, reason, name string, fn func(*testing.T)) {
	t.Helper()
	t.Run(name, func(t *testing.T) {
		if cond {
			t.Skip(reason)
		}
		fn(t)
	})
}

// fetchOutputFile downloads the output file for a batch and returns its body.
func fetchOutputFile(t *testing.T, batch *openai.Batch) string {
	t.Helper()

	client := newClient()
	resp, err := client.Files.Content(t.Context(), batch.OutputFileID)
	if err != nil {
		t.Fatalf("download output file failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil {
		t.Fatalf("read output file body failed: %v", err)
	}
	return strings.TrimSpace(string(body))
}

type processorObsPortForward struct {
	baseURL  string
	cmd      *exec.Cmd
	reader   *os.File
	waitDone chan error
	scanDone chan error
}

func startProcessorObsPortForward(t *testing.T) (*processorObsPortForward, error) {
	t.Helper()

	if testProcessorObsURL != "" {
		return &processorObsPortForward{
			baseURL: testProcessorObsURL,
		}, nil
	}

	reader, writer, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create pipe for processor port-forward: %w", err)
	}

	cmd := exec.Command("kubectl", "port-forward",
		"-n", testNamespace,
		fmt.Sprintf("svc/%s-processor-nodeport", testHelmRelease),
		":9090",
		"--address", "127.0.0.1",
	)
	cmd.Stdout = writer
	cmd.Stderr = writer

	var (
		waitDone chan error
		scanDone chan error
		success  bool
	)
	startupDone := make(chan struct{})
	defer func() {
		if success {
			return
		}
		close(startupDone)
		_ = writer.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		_ = reader.Close()
		if waitDone != nil {
			<-waitDone
		}
		if scanDone != nil {
			<-scanDone
		}
	}()

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start processor port-forward: %w", err)
	}
	_ = writer.Close()

	waitDone = make(chan error, 1)
	go func() {
		waitDone <- cmd.Wait()
	}()

	lineCh := make(chan string)
	scanDone = make(chan error, 1)
	go func() {
		scanner := bufio.NewScanner(reader)
		for scanner.Scan() {
			line := scanner.Text()
			select {
			case lineCh <- line:
			case <-startupDone:
			}
		}
		close(lineCh)
		scanDone <- scanner.Err()
	}()

	var output []string
	timeout := time.NewTimer(10 * time.Second)
	defer timeout.Stop()

	for {
		select {
		case line, ok := <-lineCh:
			if !ok {
				// Drain scanDone here so the defer cleanup doesn't block on it.
				if scanErr := <-scanDone; scanErr != nil {
					return nil, fmt.Errorf("read processor port-forward output: %w", scanErr)
				}
				scanDone = nil // prevent defer from reading it again
				return nil, fmt.Errorf("processor port-forward exited before reporting a local port:\n%s", strings.Join(output, "\n"))
			}
			output = append(output, line)
			const prefix = "Forwarding from 127.0.0.1:"
			if !strings.Contains(line, prefix) {
				continue
			}
			parts := strings.Fields(strings.SplitN(line, prefix, 2)[1])
			if len(parts) == 0 {
				return nil, fmt.Errorf("unexpected processor port-forward output: %q", line)
			}
			close(startupDone)
			success = true
			return &processorObsPortForward{
				baseURL:  "http://127.0.0.1:" + parts[0],
				cmd:      cmd,
				reader:   reader,
				waitDone: waitDone,
				scanDone: scanDone,
			}, nil
		case err := <-waitDone:
			return nil, fmt.Errorf("processor port-forward exited early: %v\n%s", err, strings.Join(output, "\n"))
		case <-timeout.C:
			return nil, fmt.Errorf("timed out waiting for processor port-forward:\n%s", strings.Join(output, "\n"))
		}
	}
}

func (pf *processorObsPortForward) Close() {
	if pf == nil {
		return
	}
	if pf.cmd != nil && pf.cmd.Process != nil {
		_ = pf.cmd.Process.Kill()
	}
	if pf.reader != nil {
		_ = pf.reader.Close()
	}
	// Use a timeout to prevent hanging if the subprocess doesn't exit cleanly.
	closeTimeout := time.After(5 * time.Second)
	if pf.waitDone != nil {
		select {
		case <-pf.waitDone:
		case <-closeTimeout:
		}
	}
	if pf.scanDone != nil {
		select {
		case <-pf.scanDone:
		case <-closeTimeout:
		}
	}
}

func (pf *processorObsPortForward) Read(path string) (int, []byte, error) {
	resp, err := http.Get(pf.baseURL + path)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, nil, err
	}
	return resp.StatusCode, body, nil
}

func readProcessorObsEndpoint(t *testing.T, path string) (int, []byte, error) {
	t.Helper()

	pf, err := startProcessorObsPortForward(t)
	if err != nil {
		return 0, nil, err
	}
	defer pf.Close()

	return pf.Read(path)
}

func waitForProcessorReady(t *testing.T, timeout time.Duration) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	var lastStatus int
	var pf *processorObsPortForward
	defer func() {
		if pf != nil {
			pf.Close()
		}
	}()

	// Wait for the processor pod to be Running and Ready before attempting
	// a port-forward. This avoids the race where kubectl port-forward fails
	// because the pod is still Pending after a delete/restart.
	podLabel := fmt.Sprintf("app.kubernetes.io/instance=%s,app.kubernetes.io/component=processor", testHelmRelease)
	waitCtx, waitCancel := context.WithDeadline(context.Background(), deadline)
	defer waitCancel()
	// Wait for the processor pod to be Running and Ready before attempting
	// a port-forward. The replacement pod may not exist yet when this runs:
	// kubectl delete returns after the old pod is fully removed, and until the
	// StatefulSet controller creates the replacement, kubectl wait matches no
	// resources and fails immediately instead of waiting. Retry while the
	// selector matches nothing, bounded by the overall deadline.
	for {
		out, err := exec.CommandContext(waitCtx, "kubectl", "wait", "pod",
			"-l", podLabel,
			"-n", testNamespace,
			"--for=condition=Ready",
			fmt.Sprintf("--timeout=%ds", int(time.Until(deadline).Seconds())),
		).CombinedOutput()
		if err == nil {
			break
		}
		if !strings.Contains(string(out), "no matching resources found") {
			t.Fatalf("processor pod not ready after %v: %v\n%s", timeout, err, out)
		}
		if time.Now().After(deadline) {
			t.Fatalf("processor pod not ready after %v: %v\n%s", timeout, err, out)
		}
		time.Sleep(time.Second)
	}

	for {
		if pf == nil {
			var err error
			pf, err = startProcessorObsPortForward(t)
			if err != nil {
				lastErr = err
				if time.Now().After(deadline) {
					t.Fatalf("processor not ready after %v: %v", timeout, lastErr)
				}
				time.Sleep(time.Second)
				continue
			}
		}

		status, _, err := pf.Read("/ready")
		if err == nil && status == http.StatusOK {
			return
		}
		lastErr = err
		lastStatus = status
		if err != nil {
			pf.Close()
			pf = nil
		}

		if time.Now().After(deadline) {
			if lastErr != nil {
				t.Fatalf("processor not ready after %v: %v", timeout, lastErr)
			}
			t.Fatalf("processor not ready after %v (status %d)", timeout, lastStatus)
		}
		time.Sleep(time.Second)
	}
}

// processorWorkload returns the Processor workload as kind/name.
func processorWorkload(t *testing.T) string {
	t.Helper()

	selector := fmt.Sprintf("app.kubernetes.io/instance=%s,app.kubernetes.io/component=processor", testHelmRelease)
	var workloads []string
	var discoveryErrors []string
	for _, kind := range []string{"deployment", "statefulset"} {
		out, err := exec.Command("kubectl", "get", kind,
			"-n", testNamespace,
			"-l", selector,
			"-o", `jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}`,
		).CombinedOutput()
		if err != nil {
			discoveryErrors = append(discoveryErrors, fmt.Sprintf("%s: %v: %s", kind, err, strings.TrimSpace(string(out))))
			continue
		}
		for _, name := range strings.Fields(string(out)) {
			workloads = append(workloads, kind+"/"+name)
		}
	}
	if len(workloads) != 1 {
		t.Fatalf("find one Processor workload with selector %q: found %v; discovery errors: %v", selector, workloads, discoveryErrors)
	}
	return workloads[0]
}

// processorReplicaCount returns the current replica count of the workload.
func processorReplicaCount(t *testing.T, workload string) int {
	t.Helper()

	out, err := exec.Command("kubectl", "get", workload,
		"-n", testNamespace, "-o", "jsonpath={.spec.replicas}").CombinedOutput()
	if err != nil {
		t.Fatalf("get Processor replica count for %s: %v\n%s", workload, err, out)
	}
	replicas, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		t.Fatalf("parse Processor replica count %q: %v", out, err)
	}
	return replicas
}

// processorWorkloadOwner returns the kind of the controller that owns the
// Processor workload, or "" when nothing owns it. On an operator-managed
// deployment the owner reconciles spec.replicas back to its own value, so the
// workload cannot be scaled directly.
func processorWorkloadOwner(workload string) string {
	out, err := exec.Command("kubectl", "get", workload,
		"-n", testNamespace,
		"-o", `jsonpath={.metadata.ownerReferences[?(@.controller==true)].kind}`).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

// processorScaleTarget names the resource whose replica field controls the
// Processor workload, as kind/name, when something other than the workload
// itself owns that count. Empty (the default) scales the workload directly.
// A deployment where an operator owns the workload sets it to the owning
// resource, e.g. "llmbatchgateway/batch-gateway", so this test can raise the
// replica count the way that deployment expects.
var (
	processorScaleTarget  = getEnvOrDefault("TEST_PROCESSOR_SCALE_TARGET", "")
	processorReplicasPath = getEnvOrDefault("TEST_PROCESSOR_REPLICAS_PATH", "/spec/replicas")
)

// scaleProcessorWorkload sets the Processor replica count and waits until that
// many replicas are ready.
//
// It waits on the observed replica count rather than `kubectl rollout status`:
// a rollout is complete as soon as the current spec is satisfied, so a scale
// that never took effect still reports success and leaves the caller believing
// it has more replicas than exist.
func scaleProcessorWorkload(workload string, replicas int) error {
	var cmd *exec.Cmd
	if processorScaleTarget != "" {
		patch := fmt.Sprintf(`[{"op":"add","path":%q,"value":%d}]`, processorReplicasPath, replicas)
		cmd = exec.Command("kubectl", "patch", processorScaleTarget,
			"-n", testNamespace, "--type=json", "-p", patch)
	} else {
		cmd = exec.Command("kubectl", "scale", workload,
			"-n", testNamespace, fmt.Sprintf("--replicas=%d", replicas))
	}
	if out, err := cmd.CombinedOutput(); err != nil {
		target := workload
		if processorScaleTarget != "" {
			target = processorScaleTarget + processorReplicasPath
		}
		return fmt.Errorf("set Processor replicas to %d via %s: %w\n%s", replicas, target, err, out)
	}
	return waitForProcessorReplicas(workload, replicas, 180*time.Second)
}

// waitForProcessorReplicas waits until the workload reports the requested
// number of ready replicas.
func waitForProcessorReplicas(workload string, replicas int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var ready int
	for {
		out, err := exec.Command("kubectl", "get", workload,
			"-n", testNamespace, "-o", "jsonpath={.status.readyReplicas}").Output()
		if err == nil {
			// readyReplicas is omitted, not zero, while no replica is ready.
			field := strings.TrimSpace(string(out))
			if field == "" {
				ready = 0
			} else if ready, err = strconv.Atoi(field); err != nil {
				return fmt.Errorf("parse ready replica count %q for %s: %w", field, workload, err)
			}
			if ready == replicas {
				return nil
			}
		}
		if time.Now().After(deadline) {
			detail := ""
			if owner := processorWorkloadOwner(workload); owner != "" {
				detail = fmt.Sprintf("; %s is owned by a %s, which may reconcile spec.replicas back to its own value",
					workload, owner)
			}
			return fmt.Errorf("wait for %d ready Processor replicas on %s: still %d after %s%s",
				replicas, workload, ready, timeout, detail)
		}
		time.Sleep(2 * time.Second)
	}
}

// processorPodNames returns the names of the Processor pods.
func processorPodNames(t *testing.T) []string {
	t.Helper()

	selector := fmt.Sprintf("app.kubernetes.io/instance=%s,app.kubernetes.io/component=processor", testHelmRelease)
	out, err := exec.Command("kubectl", "get", "pods",
		"-n", testNamespace,
		"-l", selector,
		"-o", `jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}`,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("list Processor pods: %v\n%s", err, out)
	}
	return strings.Fields(string(out))
}
