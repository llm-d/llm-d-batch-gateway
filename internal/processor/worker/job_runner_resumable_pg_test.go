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
	"encoding/json"
	"errors"
	"fmt"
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
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/metrics"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/batch_utils"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	batch_types "github.com/llm-d/llm-d-batch-gateway/internal/shared/types"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/clientset"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

// TestRunJob_Resumable_RequeueClaimResume is the PG-backed kill simulation:
// a first incarnation activates a batch and checkpoints one of two results;
// the reconciler requeues the orphan; a second processor's unified dequeue
// re-claims the row and resumes it through the real PG stores. The
// checkpointed entry must not be re-submitted, and both incarnations' result
// objects must land in one artifact in input order. The requeue must also
// fence the dead incarnation out of every subsequent write.
func TestRunJob_Resumable_RequeueClaimResume(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	migratetest.Apply(t, url)
	ctx := testLoggerCtx(t)
	const processorID = "processor-resume-pg"
	const jobID = "job-resumable-pg-resume"
	const tenantID = "tenant-1"
	inputFileID := "file-input-" + jobID

	filesRoot, fileDBClient := seedDurableInput(t, tenantID, inputFileID, []string{"test-model", "test-model"})

	cfg := &postgresql.PostgreSQLConfig{Url: url}
	batchDB, err := postgresql.NewPostgresBatchDBClient(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPostgresBatchDBClient: %v", err)
	}
	t.Cleanup(func() { _ = batchDB.Close() })
	queue, err := postgresql.NewPostgresBatchQueueClient(ctx, cfg, processorID)
	if err != nil {
		t.Fatalf("NewPostgresBatchQueueClient: %v", err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	resumable, err := postgresql.NewPostgresResumableStore(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPostgresResumableStore: %v", err)
	}
	t.Cleanup(func() { _ = resumable.Close() })
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("pgxpool: %v", err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, "TRUNCATE batch_items CASCADE"); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	// The first incarnation's dequeued claim: a validating row owned at epoch 1.
	if err := batchDB.DBStore(ctx, &db.BatchItem{
		BaseIndexes: db.BaseIndexes{ID: jobID, TenantID: tenantID},
		BaseContents: db.BaseContents{
			Status: mustJSON(t, openai.BatchStatusInfo{Status: openai.BatchStatusValidating}),
			Spec:   mustJSON(t, openai.BatchSpec{InputFileID: inputFileID, Endpoint: openai.EndpointChatCompletions}),
		},
		ProcessorID: processorID,
		Priority:    time.Now().Add(1 * time.Hour).UnixMicro(),
		Epoch:       1,
	}); err != nil {
		t.Fatalf("seed batch item: %v", err)
	}

	// Activation through the real CTE: the row flips to in_progress/resumable,
	// ownership and lease are taken, and both entries are inserted as pending.
	if err := resumable.ActivateResumableBatch(ctx, &db.ResumableActivation{
		BatchID:     jobID,
		ProcessorID: processorID,
		Epoch:       1,
		LeaseTTL:    time.Minute,
		Entries: []db.ResumableActivationEntry{
			pendingLineEntry(jobID, "req-1", 0),
			pendingLineEntry(jobID, "req-2", 1),
		},
	}); err != nil {
		t.Fatalf("ActivateResumableBatch: %v", err)
	}

	// The first incarnation checkpoints req-1, then dies.
	filesClient := mockfiles.NewMockBatchFilesClient(filesRoot)
	key, digest, size := storeCheckpointedResult(t, filesClient, tenantID, jobID, "req-1")
	if _, err := resumable.CheckpointEntryResult(ctx, jobID, stableBatchRequestID(jobID, "req-1"), processorID, 1, &db.ResumableResult{
		Status:       db.ResumableEntryCompleted,
		ResultKey:    key,
		ResultBytes:  size,
		ResultSHA256: digest,
	}); err != nil {
		t.Fatalf("CheckpointEntryResult: %v", err)
	}

	// The reconciler requeues the orphan, as the GC reconciler would.
	if err := resumable.RequeueResumableOrphan(ctx, jobID, processorID, 1, false, true); err != nil {
		t.Fatalf("RequeueResumableOrphan: %v", err)
	}

	// The requeue fences the dead incarnation out of every write: its pending
	// checkpoint at the old epoch must conflict, not silently apply.
	_, err = resumable.CheckpointEntryResult(ctx, jobID, stableBatchRequestID(jobID, "req-2"), processorID, 1, &db.ResumableResult{
		Status: db.ResumableEntryCompleted,
	})
	if !errors.Is(err, db.ErrConflict) {
		t.Fatalf("zombie checkpoint after requeue: err=%v, want ErrConflict", err)
	}

	// A second processor's unified dequeue re-claims the requeued row with a
	// fresh lease: the epoch was bumped to 2 by the requeue and to 3 by the
	// claim, and the recovery budget is preserved.
	pcfg := config.NewConfig()
	pcfg.WorkDir = t.TempDir()
	tasks, err := queue.PQDequeue(ctx, pcfg.Resumable.LeaseDuration, 1)
	if err != nil {
		t.Fatalf("PQDequeue: %v", err)
	}
	if len(tasks) != 1 || tasks[0].ID != jobID || !tasks[0].Resumable || tasks[0].Epoch != 3 {
		t.Fatalf("dequeued tasks = %+v, want the requeued %s at epoch 3 with a resumable lease", tasks, jobID)
	}

	// The second incarnation resumes through the real PG stores; only the
	// file and async-inference layers stay fake.
	asyncClient := &fakeAsyncInferenceClient{
		submittedCh: make(chan *inference.GenerateRequest),
		results:     make(chan *inference.GenerateResponse, 64),
	}
	resolver := inference.NewTestAsyncResolver(map[string]func() inference.AsyncInferenceClient{
		"test-model": func() inference.AsyncInferenceClient { return asyncClient },
	})
	p := mustNewProcessorWithID(t, pcfg, &clientset.Clientset{
		BatchDB:         batchDB,
		BatchProgressDB: batchDB,
		FileDB:          fileDBClient,
		File:            filesClient,
		Event:           mockdb.NewMockBatchEventChannelClient(),
		Queue:           queue,
		AsyncInference:  resolver,
		Resumable:       resumable,
	}, processorID)

	bctx, bcancel := context.WithCancel(context.Background())
	residueSafe := residueGate(resumable, residueCheckTimeout)
	p.broadcasters = newBroadcasterRegistry(resolver, testLogger(t), residueSafe)
	p.broadcasters.Run(bctx)
	t.Cleanup(func() {
		bcancel()
		p.broadcasters.Wait()
	})

	jobItem, err := p.poller.fetchJobItemByID(ctx, jobID)
	if err != nil {
		t.Fatalf("fetchJobItemByID: %v", err)
	}
	jobInfo, err := batch_utils.FromDBItemToJobInfoObject(jobItem)
	if err != nil {
		t.Fatalf("FromDBItemToJobInfoObject: %v", err)
	}

	env := &durableJobEnv{
		p:           p,
		dbClient:    batchDB,
		fileDB:      fileDBClient,
		filesClient: filesClient,
		asyncClient: asyncClient,
		jobItem:     jobItem,
		jobInfo:     jobInfo,
	}
	done := env.runResumedJobAsync(t, tasks[0])

	// Answer every submitted request — the resumed run must submit only the
	// unfinished entry — until the run returns.
	go func() {
		for {
			select {
			case req := <-env.asyncClient.submittedCh:
				env.asyncClient.deliver(req.RequestID, map[string]any{"choices": []any{map[string]any{"text": "ok"}}})
			case <-done:
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("runJob did not return after the resumed execution")
	}

	status := durableJobStatus(t, env)
	if status.Status != openai.BatchStatusCompleted {
		t.Fatalf("status = %s, want completed", status.Status)
	}
	wantCounts := openai.BatchRequestCounts{Total: 2, Completed: 2, Failed: 0}
	if status.RequestCounts != wantCounts {
		t.Fatalf("counts = %+v, want %+v", status.RequestCounts, wantCounts)
	}
	// The terminal document must carry the activation's in_progress_at —
	// building it from a stale in-memory status drops the timestamp.
	if status.InProgressAt == nil || *status.InProgressAt == 0 {
		t.Fatalf("in_progress_at = %v, want the activation timestamp", status.InProgressAt)
	}

	// The checkpointed entry was not re-submitted.
	if got := env.asyncClient.submitCount(); got != 1 {
		t.Fatalf("submitted requests = %d, want 1", got)
	}
	state, err := resumable.EntryResumeState(ctx, jobID)
	if err != nil {
		t.Fatalf("EntryResumeState: %v", err)
	}
	if state.Completed != 2 || state.Pending+state.InFlight+state.Failed != 0 {
		t.Fatalf("entry state = %+v, want 2 completed", state)
	}

	// Output artifact: both incarnations' objects, in input order.
	outLines := readArtifactLines(t, env,
		ucom.FileStorageName(stableFileID(jobID, env.jobItem.Epoch, metrics.FileTypeOutput), jobOutputStorageName(jobID)))
	if len(outLines) != 2 {
		t.Fatalf("output artifact lines = %d, want 2", len(outLines))
	}
	for i, want := range []string{stableBatchRequestID(jobID, "req-1"), stableBatchRequestID(jobID, "req-2")} {
		if outLines[i].ID != want {
			t.Fatalf("output line %d id = %s, want %s", i, outLines[i].ID, want)
		}
	}
	// Line 0 carries the object the earlier incarnation checkpointed; line 1
	// this run's result.
	for i, wantText := range []string{"earlier-incarnation", "ok"} {
		choices, ok := outLines[i].Response.Body["choices"].([]any)
		if !ok || len(choices) != 1 {
			t.Fatalf("output line %d body = %+v, want one choice", i, outLines[i].Response.Body)
		}
		if text, ok := choices[0].(map[string]any)["text"]; !ok || text != wantText {
			t.Fatalf("output line %d choice text = %v, want %q", i, text, wantText)
		}
	}
}

// TestRunJob_Resumable_FreshActivationKeepsInProgressAt verifies the fresh
// activation path against real Postgres: the activation CTE writes
// in_progress (and its timestamp) in the row, and the terminal document must
// carry that timestamp — building it from the stale in-memory validating
// status silently drops it.
func TestRunJob_Resumable_FreshActivationKeepsInProgressAt(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	migratetest.Apply(t, url)
	ctx := testLoggerCtx(t)
	const processorID = "processor-fresh-pg"
	const jobID = "job-resumable-pg-fresh"
	const tenantID = "tenant-1"
	inputFileID := "file-input-" + jobID

	filesRoot, fileDBClient := seedDurableInput(t, tenantID, inputFileID, []string{"test-model"})

	cfg := &postgresql.PostgreSQLConfig{Url: url}
	batchDB, err := postgresql.NewPostgresBatchDBClient(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPostgresBatchDBClient: %v", err)
	}
	t.Cleanup(func() { _ = batchDB.Close() })
	queue, err := postgresql.NewPostgresBatchQueueClient(ctx, cfg, processorID)
	if err != nil {
		t.Fatalf("NewPostgresBatchQueueClient: %v", err)
	}
	t.Cleanup(func() { _ = queue.Close() })
	resumable, err := postgresql.NewPostgresResumableStore(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPostgresResumableStore: %v", err)
	}
	t.Cleanup(func() { _ = resumable.Close() })
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("pgxpool: %v", err)
	}
	defer pool.Close()
	if _, err := pool.Exec(ctx, "TRUNCATE batch_items CASCADE"); err != nil {
		t.Fatalf("truncate: %v", err)
	}

	// A fresh validating row, as the unified dequeue delivers it — the
	// in-memory status the run starts from.
	if err := batchDB.DBStore(ctx, &db.BatchItem{
		BaseIndexes: db.BaseIndexes{ID: jobID, TenantID: tenantID},
		BaseContents: db.BaseContents{
			Status: mustJSON(t, openai.BatchStatusInfo{Status: openai.BatchStatusValidating}),
			Spec:   mustJSON(t, openai.BatchSpec{InputFileID: inputFileID, Endpoint: openai.EndpointChatCompletions}),
		},
		ProcessorID: processorID,
		Priority:    time.Now().Add(1 * time.Hour).UnixMicro(),
		Epoch:       1,
	}); err != nil {
		t.Fatalf("seed batch item: %v", err)
	}

	filesClient := mockfiles.NewMockBatchFilesClient(filesRoot)
	asyncClient := &fakeAsyncInferenceClient{
		submittedCh: make(chan *inference.GenerateRequest),
		results:     make(chan *inference.GenerateResponse, 64),
	}
	resolver := inference.NewTestAsyncResolver(map[string]func() inference.AsyncInferenceClient{
		"test-model": func() inference.AsyncInferenceClient { return asyncClient },
	})
	pcfg := config.NewConfig()
	pcfg.WorkDir = t.TempDir()
	p := mustNewProcessorWithID(t, pcfg, &clientset.Clientset{
		BatchDB:         batchDB,
		BatchProgressDB: batchDB,
		FileDB:          fileDBClient,
		File:            filesClient,
		Event:           mockdb.NewMockBatchEventChannelClient(),
		Queue:           queue,
		AsyncInference:  resolver,
		Resumable:       resumable,
	}, processorID)

	bctx, bcancel := context.WithCancel(context.Background())
	residueSafe := residueGate(resumable, residueCheckTimeout)
	p.broadcasters = newBroadcasterRegistry(resolver, testLogger(t), residueSafe)
	p.broadcasters.Run(bctx)
	t.Cleanup(func() {
		bcancel()
		p.broadcasters.Wait()
	})

	jobItem, err := p.poller.fetchJobItemByID(ctx, jobID)
	if err != nil {
		t.Fatalf("fetchJobItemByID: %v", err)
	}
	jobInfo, err := batch_utils.FromDBItemToJobInfoObject(jobItem)
	if err != nil {
		t.Fatalf("FromDBItemToJobInfoObject: %v", err)
	}
	env := &durableJobEnv{
		p:           p,
		dbClient:    batchDB,
		fileDB:      fileDBClient,
		filesClient: filesClient,
		asyncClient: asyncClient,
		jobItem:     jobItem,
		jobInfo:     jobInfo,
	}

	// A fresh (non-requeued) task: runJob activates through the real CTE.
	done := env.runResumedJobAsync(t, &db.BatchJobPriority{
		ID:    jobID,
		SLO:   time.Now().Add(1 * time.Hour),
		Epoch: 1,
	})
	go func() {
		for {
			select {
			case req := <-env.asyncClient.submittedCh:
				env.asyncClient.deliver(req.RequestID, map[string]any{"choices": []any{map[string]any{"text": "ok"}}})
			case <-done:
				return
			}
		}
	}()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("runJob did not return after the fresh execution")
	}

	status := durableJobStatus(t, env)
	if status.Status != openai.BatchStatusCompleted {
		t.Fatalf("status = %s, want completed", status.Status)
	}
	if status.InProgressAt == nil || *status.InProgressAt == 0 {
		t.Fatalf("in_progress_at = %v, want the activation timestamp", status.InProgressAt)
	}
	if status.CompletedAt != nil && *status.CompletedAt < *status.InProgressAt {
		t.Fatalf("completed_at (%d) < in_progress_at (%d): the activation must not stamp into the future", *status.CompletedAt, *status.InProgressAt)
	}
}

// activationPG is a fresh batch with one rejected and one valid line on the
// real Postgres stores.
type activationPG struct {
	t           *testing.T
	ctx         context.Context
	jobID       string
	processorID string
	pool        *pgxpool.Pool
	batchDB     db.BatchProgressDBClient
	queue       db.BatchPriorityQueueClient
	resumable   db.ResumableStore
	events      *mockdb.MockBatchEventChannelClient
	files       *mockfiles.MockBatchFilesClient
	fileDB      db.FileDBClient
	async       *fakeAsyncInferenceClient
	resolver    *inference.AsyncGatewayResolver
}

func newActivationPG(t *testing.T, jobID string) *activationPG {
	t.Helper()
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	migratetest.Apply(t, url)
	ctx := testLoggerCtx(t)
	const processorID = "processor-activation-pg"
	const tenantID = "tenant-1"
	inputFileID := "file-input-" + jobID

	filesRoot, fileDB := seedDurableInput(t, tenantID, inputFileID, []string{"unregistered-model", "test-model"})
	cfg := &postgresql.PostgreSQLConfig{Url: url}
	batchDB, err := postgresql.NewPostgresBatchDBClient(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPostgresBatchDBClient: %v", err)
	}
	t.Cleanup(func() { _ = batchDB.Close() })
	queue, err := postgresql.NewPostgresBatchQueueClient(ctx, cfg, processorID)
	if err != nil {
		t.Fatalf("NewPostgresBatchQueueClient: %v", err)
	}
	t.Cleanup(func() { _ = queue.Close() })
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
	if err := batchDB.DBStore(ctx, &db.BatchItem{
		BaseIndexes: db.BaseIndexes{ID: jobID, TenantID: tenantID},
		BaseContents: db.BaseContents{
			Status: mustJSON(t, openai.BatchStatusInfo{Status: openai.BatchStatusValidating}),
			Spec:   mustJSON(t, openai.BatchSpec{InputFileID: inputFileID, Endpoint: openai.EndpointChatCompletions}),
		},
		ProcessorID: processorID,
		Priority:    time.Now().Add(1 * time.Hour).UnixMicro(),
		Epoch:       1,
	}); err != nil {
		t.Fatalf("seed batch item: %v", err)
	}
	async := &fakeAsyncInferenceClient{
		submittedCh: make(chan *inference.GenerateRequest),
		results:     make(chan *inference.GenerateResponse, 64),
	}
	return &activationPG{
		t: t, ctx: ctx, jobID: jobID, processorID: processorID, pool: pool,
		batchDB: batchDB, queue: queue, resumable: resumable,
		events: mockdb.NewMockBatchEventChannelClient(), files: mockfiles.NewMockBatchFilesClient(filesRoot),
		fileDB: fileDB, async: async,
		resolver: inference.NewTestAsyncResolver(map[string]func() inference.AsyncInferenceClient{
			"test-model": func() inference.AsyncInferenceClient { return async },
		}),
	}
}

// newEnv builds one processor incarnation on the real Postgres stores.
func (f *activationPG) newEnv(store db.ResumableStore) *durableJobEnv {
	t := f.t
	t.Helper()
	pcfg := config.NewConfig()
	pcfg.WorkDir = t.TempDir()
	p := mustNewProcessorWithID(t, pcfg, &clientset.Clientset{
		BatchDB:         f.batchDB,
		BatchProgressDB: f.batchDB,
		FileDB:          f.fileDB,
		File:            f.files,
		Event:           f.events,
		Queue:           f.queue,
		AsyncInference:  f.resolver,
		Resumable:       store,
	}, f.processorID)
	bctx, bcancel := context.WithCancel(context.Background())
	p.broadcasters = newBroadcasterRegistry(f.resolver, testLogger(t), residueGate(f.resumable, residueCheckTimeout))
	p.broadcasters.Run(bctx)
	t.Cleanup(func() {
		bcancel()
		p.broadcasters.Wait()
	})
	jobItem, err := p.poller.fetchJobItemByID(f.ctx, f.jobID)
	if err != nil {
		t.Fatalf("fetchJobItemByID: %v", err)
	}
	jobInfo, err := batch_utils.FromDBItemToJobInfoObject(jobItem)
	if err != nil {
		t.Fatalf("FromDBItemToJobInfoObject: %v", err)
	}
	return &durableJobEnv{
		p: p, dbClient: f.batchDB, fileDB: f.fileDB, filesClient: f.files,
		asyncClient: f.async, jobItem: jobItem, jobInfo: jobInfo,
	}
}

type activationPGRow struct {
	status    openai.BatchStatusInfo
	resumable bool
	leased    bool
	epoch     int64
	entries   int
}

func (f *activationPG) row() activationPGRow {
	f.t.Helper()
	var raw []byte
	var r activationPGRow
	if err := f.pool.QueryRow(f.ctx,
		`SELECT status, resumable, owner_lease_expires_at IS NOT NULL, epoch,
			(SELECT COUNT(*) FROM batch_entries WHERE batch_id = $1)
		FROM batch_items WHERE id = $1`, f.jobID,
	).Scan(&raw, &r.resumable, &r.leased, &r.epoch, &r.entries); err != nil {
		f.t.Fatalf("read row: %v", err)
	}
	if err := json.Unmarshal(raw, &r.status); err != nil {
		f.t.Fatalf("unmarshal status: %v", err)
	}
	return r
}

func waitDone(t *testing.T, done <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatalf("%s did not return", what)
	}
}

func TestRunJob_Resumable_AbortDuringActivationPG(t *testing.T) {
	for _, commit := range []bool{false, true} {
		for _, expiry := range []bool{false, true} {
			t.Run(fmt.Sprintf("committed=%v/expiry=%v", commit, expiry), func(t *testing.T) {
				f := newActivationPG(t, "job-activation-abort-pg")
				gate := &activationReplyGate{
					ResumableStore: f.resumable, commit: commit,
					onReturn: func() {}, reached: make(chan struct{}),
				}
				env := f.newEnv(gate)
				runAbortAtGate(t, env, gate.reached, false, expiry)
				row := f.row()
				want := openai.BatchStatusValidating
				if commit {
					want = openai.BatchStatusInProgress
				} else if expiry {
					want = openai.BatchStatusExpired
				}
				if row.status.Status != want || row.resumable != commit || row.leased != commit {
					t.Fatalf("row = %+v, want %s, resumable/leased=%v", row, want, commit)
				}
				if commit && row.entries != 2 {
					t.Errorf("entries = %d, want 2 preserved after ambiguous activation", row.entries)
				}
			})
		}
	}
}

func TestRunJob_Resumable_AbortDuringRecoveryPG(t *testing.T) {
	for _, expiry := range []bool{false, true} {
		t.Run(fmt.Sprintf("expiry=%v", expiry), func(t *testing.T) {
			f := newActivationPG(t, "job-recovery-abort-pg")
			env := f.newEnv(f.resumable)
			manifest, err := env.p.preProcessJob(f.ctx, env.jobInfo)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := env.p.activateResumable(f.ctx, &jobExecutionParams{jobItem: env.jobItem, jobInfo: env.jobInfo}, manifest); err != nil {
				t.Fatal(err)
			}
			gate := &resumeEntryReadGate{ResumableStore: f.resumable, reached: make(chan struct{})}
			env = f.newEnv(gate)
			runAbortAtGate(t, env, gate.reached, true, expiry)
			row := f.row()
			want := openai.BatchStatusInProgress
			if expiry {
				want = openai.BatchStatusExpired
			}
			if row.status.Status != want || row.resumable == expiry || row.leased == expiry {
				t.Errorf("row = %+v, want %s, resumable/leased=%v", row, want, !expiry)
			}
		})
	}
}

func TestRunJob_Resumable_PreprocessErrorAfterPersistedCancelPG(t *testing.T) {
	f := newActivationPG(t, "job-preprocess-cancel-pg")
	env := f.newEnv(f.resumable)
	now := time.Now().Unix()
	cancelling := mustJSON(t, openai.BatchStatusInfo{Status: openai.BatchStatusCancelling, CancellingAt: &now})
	env.p.files.storage = &preprocessErrorFiles{BatchFilesClient: env.p.files.storage, onRead: func() error {
		return f.batchDB.DBUpdate(f.ctx, &db.BatchItem{
			BaseIndexes:  db.BaseIndexes{ID: f.jobID},
			BaseContents: db.BaseContents{Status: cancelling},
			Epoch:        1,
		}, env.jobItem.Status)
	}}
	waitDone(t, env.runResumedJobAsync(t, &db.BatchJobPriority{ID: f.jobID, Epoch: 1, SLO: time.Now().Add(time.Minute)}), "runJob")
	row := f.row()
	if row.status.Status != openai.BatchStatusCancelled || row.status.CancelledAt == nil ||
		row.status.CancellingAt == nil || *row.status.CancellingAt != now || row.resumable || row.leased || row.entries != 0 {
		t.Errorf("row = %+v, want cancelled with no activation and preserved cancelling_at", row)
	}
	if env.jobItem.ExpectedResumable == nil || *env.jobItem.ExpectedResumable {
		t.Error("persisted cancel must fence legacy writes against activation")
	}
}

// TestRunJob_Resumable_ActivationErrorAfterCommitPG runs a cancel that
// arrives after the activation committed but before its reply. The run must
// leave the activated row unchanged. The reconciler requeue and the next
// claim then finalize it as cancelled from its entries.
func TestRunJob_Resumable_ActivationErrorAfterCommitPG(t *testing.T) {
	f := newActivationPG(t, "job-resumable-pg-activation-reply")
	ctx, jobID := f.ctx, f.jobID

	// The activation commits in Postgres, then the reply is lost to the cancel.
	gate := &activationReplyGate{ResumableStore: f.resumable, commit: true, onReturn: func() {}, reached: make(chan struct{})}
	done := f.newEnv(gate).runResumedJobAsync(t, &db.BatchJobPriority{ID: jobID, SLO: time.Now().Add(1 * time.Hour), Epoch: 1})
	select {
	case <-gate.reached:
	case <-done:
		t.Fatal("runJob returned before the activation")
	case <-time.After(30 * time.Second):
		t.Fatal("runJob did not reach the activation")
	}
	activated := f.row()
	if !activated.resumable || !activated.leased || activated.status.Status != openai.BatchStatusInProgress {
		t.Fatalf("activated row = %+v, want resumable in_progress with a lease", activated)
	}

	// The API's cancel write: fenced on status, epoch and the resumable flag.
	cancelling := activated.status
	cancelling.Status = openai.BatchStatusCancelling
	cancellingAt := time.Now().Unix()
	cancelling.CancellingAt = &cancellingAt
	isResumable := true
	if err := f.batchDB.DBUpdate(ctx, &db.BatchItem{
		BaseIndexes:       db.BaseIndexes{ID: jobID},
		BaseContents:      db.BaseContents{Status: mustJSON(t, cancelling)},
		Epoch:             activated.epoch,
		ExpectedResumable: &isResumable,
	}, mustJSON(t, activated.status)); err != nil {
		t.Fatalf("write cancelling: %v", err)
	}
	if _, err := f.events.ECProducerSendEvents(ctx, []db.BatchEvent{{ID: jobID, Type: db.BatchEventCancel, TTL: 60}}); err != nil {
		t.Fatalf("send cancel event: %v", err)
	}
	waitDone(t, done, "runJob")

	left := f.row()
	if left.status.Status != openai.BatchStatusCancelling || !left.resumable || !left.leased {
		t.Fatalf("after the activation error: status = %q, resumable = %v, leased = %v, want the cancelling row unchanged",
			left.status.Status, left.resumable, left.leased)
	}

	// The lease lapses (no renewal runs), the reconciler requeues the row,
	// and the next dequeue claims it.
	if _, err := f.pool.Exec(ctx, `UPDATE batch_items SET owner_lease_expires_at = NOW() - INTERVAL '1 second' WHERE id = $1`, jobID); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if err := f.resumable.RequeueResumableOrphan(ctx, jobID, f.processorID, left.epoch, true, true); err != nil {
		t.Fatalf("RequeueResumableOrphan: %v", err)
	}
	tasks, err := f.queue.PQDequeue(ctx, config.NewConfig().Resumable.LeaseDuration, 1)
	if err != nil {
		t.Fatalf("PQDequeue: %v", err)
	}
	if len(tasks) != 1 || tasks[0].ID != jobID || !tasks[0].Resumable {
		t.Fatalf("dequeued tasks = %+v, want the requeued resumable %s", tasks, jobID)
	}
	pickup := f.newEnv(f.resumable)
	waitDone(t, pickup.runResumedJobAsync(t, tasks[0]), "the pickup")

	final := f.row()
	if final.status.Status != openai.BatchStatusCancelled || final.status.CancelledAt == nil {
		t.Fatalf("after pickup: status = %q, cancelled_at = %v, want cancelled", final.status.Status, final.status.CancelledAt)
	}
	if final.resumable || final.leased {
		t.Errorf("after pickup: resumable = %v, leased = %v, want both cleared", final.resumable, final.leased)
	}
	if final.status.InProgressAt == nil || *final.status.InProgressAt != *activated.status.InProgressAt ||
		final.status.CancellingAt == nil || *final.status.CancellingAt != cancellingAt {
		t.Errorf("after pickup: in_progress_at = %v, cancelling_at = %v, want %d and %d",
			final.status.InProgressAt, final.status.CancellingAt, *activated.status.InProgressAt, cancellingAt)
	}
	if want := (openai.BatchRequestCounts{Total: 2, Failed: 2}); final.status.RequestCounts != want {
		t.Errorf("after pickup: counts = %+v, want %+v", final.status.RequestCounts, want)
	}
	errLines := readArtifactLines(t, pickup,
		ucom.FileStorageName(stableFileID(jobID, final.epoch, metrics.FileTypeError), jobErrorStorageName(jobID)))
	if len(errLines) != 2 || errLines[1].Error == nil || errLines[1].Error.Code != string(batch_types.ErrCodeBatchCancelled) {
		t.Errorf("error artifact = %+v, want the rejected line and a not-executed cancelled line", errLines)
	}
	folder, err := ucom.GetFolderNameByTenantID(pickup.jobInfo.TenantID)
	if err != nil {
		t.Fatalf("GetFolderNameByTenantID: %v", err)
	}
	rejectedKey := resumableResultKey(jobID, stableBatchRequestID(jobID, "req-1"))
	if _, _, err := f.files.Retrieve(ctx, rejectedKey, folder); err == nil {
		t.Errorf("result object %s survived the finalization", rejectedKey)
	}
	if got := f.async.submitCount(); got != 0 {
		t.Errorf("submitted requests = %d, want 0", got)
	}
}

// activationAbortGate runs the real activation on a context that the test
// aborts, as the SLO deadline aborts the run's context.
type activationAbortGate struct {
	db.ResumableStore
	reached chan struct{}
	abort   context.CancelCauseFunc
}

func (g *activationAbortGate) ActivateResumableBatch(ctx context.Context, activation *db.ResumableActivation) error {
	ctx, g.abort = context.WithCancelCause(ctx)
	close(g.reached)
	return g.ResumableStore.ActivateResumableBatch(ctx, activation)
}

// TestRunJob_Resumable_ActivationBlockedByCancelPG uses real row locks: the
// API's cancel write holds the row while the activation waits for it. The
// activation is aborted (as by the SLO deadline), and the failed write that
// follows also waits for the row. When the cancel commits, Postgres refuses
// the failed write. The cancel event arrives after the run, so only a re-read
// can finalize the cancel.
func TestRunJob_Resumable_ActivationBlockedByCancelPG(t *testing.T) {
	f := newActivationPG(t, "job-resumable-pg-activation-blocked")
	ctx, jobID := f.ctx, f.jobID

	// The API's cancel transaction: it holds the row lock until it commits.
	cancellingAt := time.Now().Unix()
	tx, err := f.pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin cancel: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `UPDATE batch_items SET status = $2 WHERE id = $1 AND epoch = 1 AND resumable = FALSE`, jobID,
		mustJSON(t, openai.BatchStatusInfo{Status: openai.BatchStatusCancelling, CancellingAt: &cancellingAt})); err != nil {
		t.Fatalf("write cancelling: %v", err)
	}

	gate := &activationAbortGate{ResumableStore: f.resumable, reached: make(chan struct{})}
	done := f.newEnv(gate).runResumedJobAsync(t, &db.BatchJobPriority{ID: jobID, SLO: time.Now().Add(1 * time.Hour), Epoch: 1})
	select {
	case <-gate.reached:
	case <-done:
		t.Fatal("runJob returned before the activation")
	case <-time.After(30 * time.Second):
		t.Fatal("runJob did not reach the activation")
	}
	// waitForLock waits until a statement with the given prefix waits for a
	// row lock.
	waitForLock := func(prefix string) {
		t.Helper()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		deadline := time.After(30 * time.Second)
		for {
			var waiting bool
			if err := f.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE wait_event_type = 'Lock' AND left(ltrim(query), length($1)) = $1)`, prefix).Scan(&waiting); err != nil {
				t.Fatalf("pg_stat_activity: %v", err)
			}
			if waiting {
				return
			}
			select {
			case <-ticker.C:
			case <-done:
				t.Fatalf("runJob returned before %q waited for the row lock", prefix)
			case <-deadline:
				t.Fatalf("%q never waited for the row lock", prefix)
			}
		}
	}
	waitForLock("WITH candidate")
	gate.abort(context.DeadlineExceeded)
	waitForLock("UPDATE batch_items SET")
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit cancel: %v", err)
	}
	waitDone(t, done, "runJob")
	// The event arrives after the run; nothing consumes it.
	if _, err := f.events.ECProducerSendEvents(ctx, []db.BatchEvent{{ID: jobID, Type: db.BatchEventCancel, TTL: 60}}); err != nil {
		t.Fatalf("send cancel event: %v", err)
	}

	final := f.row()
	if final.status.Status != openai.BatchStatusCancelled || final.status.CancelledAt == nil {
		t.Fatalf("status = %q, cancelled_at = %v, want cancelled", final.status.Status, final.status.CancelledAt)
	}
	if final.status.CancellingAt == nil || *final.status.CancellingAt != cancellingAt {
		t.Errorf("cancelling_at = %v, want %d", final.status.CancellingAt, cancellingAt)
	}
	if final.resumable || final.leased || final.entries != 0 {
		t.Errorf("resumable = %v, leased = %v, entries = %d, want no activation", final.resumable, final.leased, final.entries)
	}
}
