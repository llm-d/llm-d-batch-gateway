/*
Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package worker

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	db "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
	batch_types "github.com/llm-d/llm-d-batch-gateway/internal/shared/types"
	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

// concurrencyProbe counts in-flight inference calls across every mock client
// and records the peak, so a test can assert the configured global ceiling.
type concurrencyProbe struct {
	inFlight atomic.Int64
	peak     atomic.Int64
	hold     time.Duration
}

func (c *concurrencyProbe) generate(_ context.Context, req *inference.GenerateRequest) (*inference.GenerateResponse, *inference.ClientError) {
	cur := c.inFlight.Add(1)
	for {
		old := c.peak.Load()
		if cur <= old || c.peak.CompareAndSwap(old, cur) {
			break
		}
	}
	time.Sleep(c.hold)
	c.inFlight.Add(-1)
	return &inference.GenerateResponse{
		RequestID: req.RequestID,
		Response:  []byte(`{"choices":[{"message":{"content":"hello"}}]}`),
	}, nil
}

// setupConcurrencyJob mirrors setupExecutionJob but drives an existing
// processor, so several jobs share one Processor (and its semaphores).
// It returns the activated batch's DB item and result sink alongside the
// job info, ready for a direct executeJob call.
func setupConcurrencyJob(t *testing.T, env *testProcessorEnv, jobID string, requests []batch_types.Request, modelToSafe map[string]string) (*batch_types.JobInfo, *db.BatchItem, *batchResultStore) {
	t.Helper()

	tenantID := "tenant-1"
	jobRootDir, err := env.p.jobRootDir(jobID, tenantID)
	if err != nil {
		t.Fatalf("jobRootDir: %v", err)
	}
	if err := os.MkdirAll(jobRootDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	inputPath := filepath.Join(jobRootDir, "input.jsonl")
	rawInput := writeInputJSONL(t, inputPath, requests)
	allEntries := planEntriesFromLines(rawInput)

	safeToModel := make(map[string]string, len(modelToSafe))
	modelEntries := make(map[string][]planEntry)
	for model, safe := range modelToSafe {
		safeToModel[safe] = model
	}
	for i, req := range requests {
		safe := modelToSafe[req.Body["model"].(string)]
		modelEntries[safe] = append(modelEntries[safe], allEntries[i])
	}

	plansDir := filepath.Join(jobRootDir, "plans")
	for safe, entries := range modelEntries {
		writePlanFile(t, plansDir, safe, entries)
	}
	writeModelMap(t, jobRootDir, modelMapFile{
		ModelToSafe: modelToSafe,
		SafeToModel: safeToModel,
		LineCount:   int64(len(requests)),
	})

	customIDs := make([]string, len(requests))
	for i, req := range requests {
		customIDs[i] = req.CustomID
	}
	sink, item := activateJobEntries(t, env.p, jobID, tenantID, customIDs)

	return &batch_types.JobInfo{JobID: jobID, TenantID: tenantID}, item, sink
}

// TestExecuteJob_GlobalConcurrencyAcrossJobs pins the documented contract of
// concurrency.global: one hard ceiling on in-flight inference requests across
// all workers and jobs (config.go, flow-control-setup.md). Regression: since
// the channel-based pipeline refactor, every job built its own global
// semaphore, so two jobs at global=2 put 4 requests in flight.
func TestExecuteJob_GlobalConcurrencyAcrossJobs(t *testing.T) {
	testCases := []struct {
		name        string
		jobs        int
		global      int
		perEndpoint int
	}{
		{name: "control: one job", jobs: 1, global: 2, perEndpoint: 2},
		{name: "two jobs", jobs: 2, global: 2, perEndpoint: 2},
		{name: "two jobs, global 1", jobs: 2, global: 1, perEndpoint: 1},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := config.NewConfig()
			cfg.WorkDir = t.TempDir()
			cfg.Concurrency.Global = tc.global
			cfg.Concurrency.PerEndpoint = tc.perEndpoint
			cfg.Concurrency.AIMD.Enabled = false

			probe := &concurrencyProbe{hold: 150 * time.Millisecond}
			// Two distinct endpoints (one per model) sharing the probe, so the
			// per-endpoint ceilings never bind tighter than the global one.
			mockA := &mockInferenceClient{generateFn: probe.generate}
			mockB := &mockInferenceClient{generateFn: probe.generate}

			env := newTestProcessorEnv(t, cfg, mockA)
			env.p.inference = inference.NewPerModelClientResolver(map[string]inference.InferenceClient{
				"m1": mockA,
				"m2": mockB,
			})
			initTestEndpointLimits(t, env.p, cfg)

			makeRequests := func(prefix, model string, n int) []batch_types.Request {
				reqs := make([]batch_types.Request, n)
				for i := range reqs {
					reqs[i] = batch_types.Request{
						CustomID: fmt.Sprintf("%s%d", prefix, i),
						Method:   "POST",
						URL:      "/v1/chat/completions",
						Body:     map[string]interface{}{"model": model},
					}
				}
				return reqs
			}

			models := []string{"m1", "m2"}
			var wg sync.WaitGroup
			for j := 0; j < tc.jobs; j++ {
				jobID := fmt.Sprintf("job-%d", j)
				model := models[j%len(models)]
				jobInfo, jobItem, sink := setupConcurrencyJob(t, env, jobID, makeRequests("r", model, 10), map[string]string{model: model})
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, err := env.p.executeJob(testLoggerCtx(t), &jobExecutionParams{
						updater:    NewStatusUpdater(env.dbClient),
						jobInfo:    jobInfo,
						jobItem:    jobItem,
						resultSink: sink,
					})
					if err != nil {
						t.Errorf("executeJob(%s): %v", jobID, err)
					}
				}()
			}
			wg.Wait()

			if got, want := probe.peak.Load(), int64(tc.global); got > want {
				t.Errorf("peak in-flight requests = %d, want <= concurrency.global = %d", got, want)
			}
		})
	}
}
