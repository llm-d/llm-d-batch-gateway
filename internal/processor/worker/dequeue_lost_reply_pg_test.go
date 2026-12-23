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
	"errors"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	db "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	mockdb "github.com/llm-d/llm-d-batch-gateway/internal/database/mock"
	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql"
	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql/migrate/migratetest"
	mockfiles "github.com/llm-d/llm-d-batch-gateway/internal/files_store/mock"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/clientset"
	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

// lostReplyDequeueQueue commits a claim and then reports a broken connection,
// for the first claims of each kind.
type lostReplyDequeueQueue struct {
	db.BatchPriorityQueueClient
	loseDequeues, loseReclaims int
	afterLostDequeue           func()
}

func (q *lostReplyDequeueQueue) PQDequeue(ctx context.Context, lease time.Duration, maxItems int) ([]*db.BatchJobPriority, error) {
	jobs, err := q.BatchPriorityQueueClient.PQDequeue(ctx, lease, maxItems)
	if err != nil || len(jobs) == 0 || q.loseDequeues == 0 {
		return jobs, err
	}
	q.loseDequeues--
	if q.afterLostDequeue != nil {
		q.afterLostDequeue()
	}
	return nil, errors.New("connection reset by peer")
}

func (q *lostReplyDequeueQueue) PQReclaimUnstarted(ctx context.Context, running []string) ([]*db.BatchJobPriority, error) {
	jobs, err := q.BatchPriorityQueueClient.PQReclaimUnstarted(ctx, running)
	if err != nil || len(jobs) == 0 || q.loseReclaims == 0 {
		return jobs, err
	}
	q.loseReclaims--
	return nil, errors.New("connection reset by peer")
}

// failFirstGetDB fails the first reads of a batch row.
type failFirstGetDB struct {
	db.BatchDBClient
	failures int
}

func (d *failFirstGetDB) DBGet(ctx context.Context, query *db.BatchQuery, includeStatic bool, start, limit int) ([]*db.BatchItem, int, bool, error) {
	if d.failures > 0 {
		d.failures--
		return nil, 0, false, errors.New("connection reset by peer")
	}
	return d.BatchDBClient.DBGet(ctx, query, includeStatic, start, limit)
}

// TestRunPollingLoop_DequeueLostReply runs the polling loop on PostgreSQL. The
// claim of the first dequeue commits, but the loop only sees an error. The batch
// must still be processed once, and a batch that is already being processed must
// not lose its epoch.
func TestRunPollingLoop_DequeueLostReply(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	migratetest.Apply(t, url)

	for _, tc := range []struct {
		name         string
		loseReclaims int
		cancel       bool // the user cancels before the batch is reclaimed
		failGets     int
		want         openai.BatchStatus
		wantRequests int
	}{
		{name: "batch completes", want: openai.BatchStatusCompleted, wantRequests: 1},
		{name: "reply of the reclaim is lost too", loseReclaims: 1, want: openai.BatchStatusCompleted, wantRequests: 1},
		{name: "batch cancelled in between", cancel: true, want: openai.BatchStatusCancelled},
		{name: "batch cancelled in between and first read fails", cancel: true, failGets: 1, want: openai.BatchStatusCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, stop := context.WithTimeout(testLoggerCtx(t), 30*time.Second)
			defer stop()
			const processorID = "processor-lost-reply"
			const jobID = "job-dequeue-lost-reply"
			const runningID = "job-already-running"
			const tenantID = "tenant-1"
			inputFileID := "file-input-" + jobID
			filesRoot, fileDB := seedDurableInput(t, tenantID, inputFileID, []string{"test-model"})

			cfg := &postgresql.PostgreSQLConfig{Url: url}
			batchDB, err := postgresql.NewPostgresBatchDBClient(ctx, cfg)
			if err != nil {
				t.Fatalf("NewPostgresBatchDBClient: %v", err)
			}
			t.Cleanup(func() { _ = batchDB.Close() })
			pgQueue, err := postgresql.NewPostgresBatchQueueClient(ctx, cfg, processorID)
			if err != nil {
				t.Fatalf("NewPostgresBatchQueueClient: %v", err)
			}
			t.Cleanup(func() { _ = pgQueue.Close() })
			resumable, err := postgresql.NewPostgresResumableStore(ctx, cfg)
			if err != nil {
				t.Fatalf("NewPostgresResumableStore: %v", err)
			}
			t.Cleanup(func() { _ = resumable.Close() })
			pool, err := pgxpool.New(ctx, url)
			if err != nil {
				t.Fatalf("pgxpool: %v", err)
			}
			t.Cleanup(pool.Close)
			if _, err := pool.Exec(ctx, "TRUNCATE batch_items CASCADE"); err != nil {
				t.Fatalf("truncate: %v", err)
			}

			seed := func(id, owner string, epoch int64) {
				t.Helper()
				if err := batchDB.DBStore(ctx, &db.BatchItem{
					BaseIndexes: db.BaseIndexes{ID: id, TenantID: tenantID},
					BaseContents: db.BaseContents{
						Status: mustJSON(t, openai.BatchStatusInfo{Status: openai.BatchStatusValidating}),
						Spec:   mustJSON(t, openai.BatchSpec{InputFileID: inputFileID, Endpoint: openai.EndpointChatCompletions}),
					},
					ProcessorID: owner,
					Priority:    time.Now().Add(time.Hour).UnixMicro(),
					Epoch:       epoch,
				}); err != nil {
					t.Fatalf("seed %s: %v", id, err)
				}
			}
			seed(jobID, "", 0)
			seed(runningID, processorID, 1)

			queue := &lostReplyDequeueQueue{BatchPriorityQueueClient: pgQueue, loseDequeues: 1, loseReclaims: tc.loseReclaims}
			if tc.cancel {
				queue.afterLostDequeue = func() {
					if _, err := pool.Exec(ctx,
						`UPDATE batch_items SET status = jsonb_set(status, '{status}', '"cancelling"') WHERE id = $1`, jobID); err != nil {
						t.Errorf("cancel: %v", err)
					}
				}
			}

			asyncClient := &fakeAsyncInferenceClient{
				submittedCh: make(chan *inference.GenerateRequest),
				results:     make(chan *inference.GenerateResponse, 1),
			}
			resolver := inference.NewTestAsyncResolver(map[string]func() inference.AsyncInferenceClient{
				"test-model": func() inference.AsyncInferenceClient { return asyncClient },
			})
			pcfg := config.NewConfig()
			pcfg.WorkDir = t.TempDir()
			pcfg.PollInterval = 10 * time.Millisecond
			p := mustNewProcessorWithID(t, pcfg, &clientset.Clientset{
				BatchDB:         batchDB,
				BatchProgressDB: batchDB,
				FileDB:          fileDB,
				File:            mockfiles.NewMockBatchFilesClient(filesRoot),
				Event:           mockdb.NewMockBatchEventChannelClient(),
				Queue:           queue,
				AsyncInference:  resolver,
				Resumable:       resumable,
			}, processorID)
			p.poller = NewPoller(queue, &failFirstGetDB{BatchDBClient: batchDB, failures: tc.failGets})
			p.running.Store(&db.BatchJobPriority{ID: runningID}, struct{}{})

			bctx, bcancel := context.WithCancel(context.Background())
			p.broadcasters = newBroadcasterRegistry(resolver, testLogger(t), residueGate(resumable, residueCheckTimeout))
			p.broadcasters.Run(bctx)
			t.Cleanup(func() {
				bcancel()
				p.broadcasters.Wait()
			})
			go func() {
				for {
					select {
					case req := <-asyncClient.submittedCh:
						asyncClient.deliver(req.RequestID, map[string]any{"choices": []any{map[string]any{"text": "ok"}}})
					case <-bctx.Done():
						return
					}
				}
			}()

			pollCtx, stopPolling := context.WithCancel(ctx)
			loopDone := make(chan error, 1)
			go func() { loopDone <- p.runPollingLoop(pollCtx, ctx) }()

			deadline := time.Now().Add(10 * time.Second)
			for !getDBJobStatus(t, batchDB, jobID).IsTerminal() && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			stopPolling()
			if err := <-loopDone; err != nil {
				t.Fatalf("runPollingLoop: %v", err)
			}
			p.wg.Wait()

			if got := getDBJobStatus(t, batchDB, jobID); got != tc.want {
				t.Fatalf("status = %s, want %s", got, tc.want)
			}
			if got := asyncClient.submitCount(); got != tc.wantRequests {
				t.Errorf("submitted requests = %d, want %d", got, tc.wantRequests)
			}
			if queue.loseDequeues != 0 || queue.loseReclaims != 0 {
				t.Errorf("not every reply was lost: %d dequeues, %d reclaims left", queue.loseDequeues, queue.loseReclaims)
			}
			var epoch int64
			if err := pool.QueryRow(ctx, "SELECT epoch FROM batch_items WHERE id = $1", runningID).Scan(&epoch); err != nil {
				t.Fatalf("read running job: %v", err)
			}
			if epoch != 1 {
				t.Errorf("the reclaim took a running job: epoch %d, want 1", epoch)
			}
		})
	}
}
