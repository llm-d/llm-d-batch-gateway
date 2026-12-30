package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	db "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	mockdb "github.com/llm-d/llm-d-batch-gateway/internal/database/mock"
	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql"
	mockfiles "github.com/llm-d/llm-d-batch-gateway/internal/files_store/mock"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/clientset"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

// ID-only recovery tests seed legacy rows directly, bypassing PQClaimOwned.
// Snapshot the seed epoch once so retries exercise the same fence as startup.
func (p *Processor) recoverJob(ctx context.Context, jobID string) error {
	item, err := p.poller.fetchJobItemByID(ctx, jobID)
	if err != nil {
		return err
	}
	task := &db.BatchJobPriority{ID: jobID}
	if item != nil {
		task.Epoch = item.Epoch
	}
	return p.recoverClaimedJob(ctx, task)
}

func newRecoveryTestProcessor(t *testing.T, workDir string) (*Processor, db.BatchProgressDBClient, *spyPQ) {
	t.Helper()

	batchDB := newMockBatchDBClient()
	pq := mockdb.NewMockBatchPriorityQueueClient()
	pq.OnClaimOwned = mockClaimOwned(batchDB, "test-processor")
	spyQueue := &spyPQ{inner: pq}

	cfg := config.NewConfig()
	cfg.WorkDir = workDir

	p, err := NewProcessor(cfg, &clientset.Clientset{
		BatchDB:         batchDB,
		BatchProgressDB: batchDB,
		FileDB:          newMockFileDBClient(),
		File:            mockfiles.NewMockBatchFilesClient(t.TempDir()),
		Queue:           spyQueue,
		Event:           mockdb.NewMockBatchEventChannelClient(),
		Inference:       inference.NewSingleClientResolver(&fakeInferenceClient{}),
		Resumable:       mockdb.NewMockResumableStore(),
	}, "test-processor", testLogger(t))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	p.poller = NewPoller(spyQueue, batchDB)
	p.updater = NewStatusUpdater(batchDB)

	return p, batchDB, spyQueue
}

func seedDBJobWithStatus(t *testing.T, dbClient db.BatchProgressDBClient, jobID, tenantID string, status openai.BatchStatus, counts *openai.BatchRequestCounts) {
	t.Helper()

	slo := time.Now().UTC().Add(24 * time.Hour)
	seedDBJobWithStatusAndSLO(t, dbClient, jobID, tenantID, status, counts, slo)
}

func seedDBJobWithStatusAndSLO(t *testing.T, dbClient db.BatchProgressDBClient, jobID, tenantID string, status openai.BatchStatus, counts *openai.BatchRequestCounts, slo time.Time) {
	t.Helper()
	seedDBJobWithStatusAndSLOAndResumable(t, dbClient, jobID, tenantID, status, counts, slo, false)
}

func seedResumableDBJobWithStatus(t *testing.T, dbClient db.BatchDBClient, jobID, tenantID string, status openai.BatchStatus, counts *openai.BatchRequestCounts) {
	t.Helper()
	seedDBJobWithStatusAndSLOAndResumable(t, dbClient, jobID, tenantID, status, counts, time.Now().UTC().Add(24*time.Hour), true)
}

func seedDBJobWithStatusAndSLOAndResumable(t *testing.T, dbClient db.BatchDBClient, jobID, tenantID string, status openai.BatchStatus, counts *openai.BatchRequestCounts, slo time.Time, resumable bool) {
	t.Helper()

	expiresAt := slo.Unix()
	statusInfo := openai.BatchStatusInfo{
		Status:    status,
		ExpiresAt: &expiresAt,
	}
	if counts != nil {
		statusInfo.RequestCounts = *counts
	}
	statusBytes, _ := json.Marshal(statusInfo)

	specInfo := openai.BatchSpec{
		InputFileID:      "file-input-1",
		Endpoint:         "/v1/chat/completions",
		CompletionWindow: "24h",
	}
	specBytes, _ := json.Marshal(specInfo)

	item := &db.BatchItem{
		BaseIndexes: db.BaseIndexes{
			ID:       jobID,
			TenantID: tenantID,
		},
		BaseContents: db.BaseContents{
			Status: statusBytes,
			Spec:   specBytes,
		},
		Priority:  slo.UTC().UnixMicro(),
		Resumable: resumable,
	}
	if err := dbClient.DBStore(context.Background(), item); err != nil {
		t.Fatalf("seed DB job: %v", err)
	}
}

func createJobDir(t *testing.T, p *Processor, jobID, tenantID string) string {
	t.Helper()
	jobDir, err := p.jobRootDir(jobID, tenantID)
	if err != nil {
		t.Fatalf("jobRootDir: %v", err)
	}
	if err := os.MkdirAll(jobDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	return jobDir
}

func assertJobDirRemoved(t *testing.T, p *Processor, jobID, tenantID string) {
	t.Helper()
	jobDir, err := p.jobRootDir(jobID, tenantID)
	if err != nil {
		t.Fatalf("jobRootDir: %v", err)
	}
	if _, err := os.Stat(jobDir); !os.IsNotExist(err) {
		t.Errorf("expected job directory to be removed: %s", jobDir)
	}
}

func getDBJobStatus(t *testing.T, dbClient db.BatchProgressDBClient, jobID string) openai.BatchStatus {
	t.Helper()
	items, _, _, err := dbClient.DBGet(context.Background(),
		&db.BatchQuery{BaseQuery: db.BaseQuery{IDs: []string{jobID}}},
		true, 0, 1)
	if err != nil {
		t.Fatalf("DBGet: %v", err)
	}
	if len(items) == 0 {
		t.Fatalf("job %s not found in DB", jobID)
	}
	var info openai.BatchStatusInfo
	if err := json.Unmarshal(items[0].Status, &info); err != nil {
		t.Fatalf("unmarshal status: %v", err)
	}
	return info.Status
}

// --- Tests ---

// newRecoveryTestProcessorWithQueryFilter is like newRecoveryTestProcessor but
// installs a QueryFilter on the mock BatchDB that respects ProcessorID and
// HasProcessorID query fields — matching the real Postgres behavior.
func newRecoveryTestProcessorWithQueryFilter(t *testing.T, workDir string) (*Processor, *mockdb.MockDBClient[db.BatchItem, db.BatchQuery], *spyPQ) {
	t.Helper()

	batchDB := mockdb.NewMockDBClient[db.BatchItem, db.BatchQuery](
		func(b *db.BatchItem) string { return b.ID },
		func(q *db.BatchQuery) *db.BaseQuery { return &q.BaseQuery },
	)
	batchDB.QueryFilter = func(item *db.BatchItem, query *db.BatchQuery) bool {
		if query.ProcessorID != "" && item.ProcessorID != query.ProcessorID {
			return false
		}
		if query.HasProcessorID && item.ProcessorID == "" {
			return false
		}
		return true
	}

	pq := mockdb.NewMockBatchPriorityQueueClient()
	pq.OnClaimOwned = mockClaimOwned(batchDB, "test-processor")
	spyQueue := &spyPQ{inner: pq}

	cfg := config.NewConfig()
	cfg.WorkDir = workDir

	p, err := NewProcessor(cfg, &clientset.Clientset{
		BatchDB:         batchDB,
		BatchProgressDB: batchDB,
		FileDB:          newMockFileDBClient(),
		File:            mockfiles.NewMockBatchFilesClient(t.TempDir()),
		Queue:           spyQueue,
		Event:           mockdb.NewMockBatchEventChannelClient(),
		Inference:       inference.NewSingleClientResolver(&fakeInferenceClient{}),
		Resumable:       mockdb.NewMockResumableStore(),
	}, "test-processor", testLogger(t))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	p.poller = NewPoller(spyQueue, batchDB)
	p.updater = NewStatusUpdater(batchDB)

	return p, batchDB, spyQueue
}

func TestRecoverOwnedJobs(t *testing.T) {
	t.Run("recovers jobs owned by this processor", func(t *testing.T) {
		workDir := t.TempDir()
		p, batchDB, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)

		// Seed two jobs owned by this processor (validating → re-enqueue;
		// a non-resumable execution status → fail closed) and one owned by another.
		seedDBJobWithStatus(t, batchDB, "owned-1", "tenant-1", openai.BatchStatusValidating, nil)
		seedDBJobWithStatus(t, batchDB, "owned-2", "tenant-1", openai.BatchStatusFinalizing, nil)
		seedDBJobWithStatus(t, batchDB, "other-1", "tenant-1", openai.BatchStatusInProgress, nil)

		// Set processor_id on owned items.
		setProcessorID(t, batchDB, "owned-1", p.processorID)
		setProcessorID(t, batchDB, "owned-2", p.processorID)
		setProcessorID(t, batchDB, "other-1", "other-processor")

		// Create job dirs so recovery can find artifacts.
		createJobDir(t, p, "owned-1", "tenant-1")
		createJobDir(t, p, "owned-2", "tenant-1")

		ctx := testLoggerCtx(t)
		if err := p.recoverOwnedJobs(ctx); err != nil {
			t.Fatalf("recoverOwnedJobs: %v", err)
		}

		// owned-1 was validating → re-enqueued. owned-2 was finalizing, a
		// non-resumable execution status → failed closed. other-1 untouched.
		if spyQueue.EnqueueCalls() != 1 {
			t.Errorf("expected exactly 1 re-enqueue, got %d", spyQueue.EnqueueCalls())
		}
		if got := getDBJobStatus(t, batchDB, "owned-2"); got != openai.BatchStatusFailed {
			t.Errorf("expected owned-2 to fail closed, got %s", got)
		}

		// Verify other-1 is untouched (still in_progress).
		otherStatus := getDBJobStatus(t, batchDB, "other-1")
		if otherStatus != openai.BatchStatusInProgress {
			t.Errorf("expected other-1 to remain in_progress, got %s", otherStatus)
		}
	})

	t.Run("no owned jobs is a no-op", func(t *testing.T) {
		workDir := t.TempDir()
		p, batchDB, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)

		// Seed a job owned by a different processor.
		seedDBJobWithStatus(t, batchDB, "other-1", "tenant-1", openai.BatchStatusInProgress, nil)
		setProcessorID(t, batchDB, "other-1", "other-processor")

		ctx := testLoggerCtx(t)
		if err := p.recoverOwnedJobs(ctx); err != nil {
			t.Fatalf("recoverOwnedJobs: %v", err)
		}

		if spyQueue.EnqueueCalls() != 0 {
			t.Errorf("expected 0 enqueue calls, got %d", spyQueue.EnqueueCalls())
		}
	})

	t.Run("claim error is returned", func(t *testing.T) {
		workDir := t.TempDir()
		p, _, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)

		claimErr := fmt.Errorf("connection refused")
		spyQueue.inner.(*mockdb.MockBatchPriorityQueueClient).OnClaimOwned = func(context.Context) ([]*db.BatchJobPriority, error) {
			return nil, claimErr
		}

		ctx := testLoggerCtx(t)
		if err := p.recoverOwnedJobs(ctx); !errors.Is(err, claimErr) {
			t.Fatalf("expected claim error, got %v", err)
		}
	})

	t.Run("legacy recovery error remains best effort", func(t *testing.T) {
		workDir := t.TempDir()
		p, _, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)
		queue := spyQueue.inner.(*mockdb.MockBatchPriorityQueueClient)
		queue.OnClaimOwned = func(context.Context) ([]*db.BatchJobPriority, error) {
			return []*db.BatchJobPriority{{ID: "legacy-1"}}, nil
		}
		p.poller.db = &failOnGetDB{err: errors.New("transient read failure")}

		if err := p.recoverOwnedJobs(testLoggerCtx(t)); err != nil {
			t.Fatalf("legacy recovery error must not abort startup: %v", err)
		}
	})

	t.Run("claimed resumable marker makes follow-up read error fatal", func(t *testing.T) {
		workDir := t.TempDir()
		p, _, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)
		readErr := errors.New("transient read failure")
		queue := spyQueue.inner.(*mockdb.MockBatchPriorityQueueClient)
		queue.OnClaimOwned = func(context.Context) ([]*db.BatchJobPriority, error) {
			return []*db.BatchJobPriority{{ID: "resumable-1", Resumable: true}}, nil
		}
		p.poller.db = &failOnGetDB{err: readErr}

		if err := p.recoverOwnedJobs(testLoggerCtx(t)); !errors.Is(err, readErr) {
			t.Fatalf("resumable read failure must abort startup: %v", err)
		}
	})

	t.Run("claims every owned job in one call", func(t *testing.T) {
		workDir := t.TempDir()
		p, batchDB, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)

		for i := 1; i <= 5; i++ {
			id := fmt.Sprintf("owned-%d", i)
			seedDBJobWithStatus(t, batchDB, id, "tenant-1", openai.BatchStatusValidating, nil)
			setProcessorID(t, batchDB, id, p.processorID)
			createJobDir(t, p, id, "tenant-1")
		}

		ctx := testLoggerCtx(t)
		if err := p.recoverOwnedJobs(ctx); err != nil {
			t.Fatalf("recoverOwnedJobs: %v", err)
		}

		if spyQueue.EnqueueCalls() != 5 {
			t.Errorf("expected 5 re-enqueue calls, got %d", spyQueue.EnqueueCalls())
		}
	})

	t.Run("fails job past its recovery budget", func(t *testing.T) {
		workDir := t.TempDir()
		p, batchDB, _ := newRecoveryTestProcessorWithQueryFilter(t, workDir)

		id := "poison-1"
		seedDBJobWithStatus(t, batchDB, id, "tenant-1", openai.BatchStatusFinalizing, &openai.BatchRequestCounts{Total: 10, Completed: 10})
		setProcessorID(t, batchDB, id, p.processorID)

		// Set attempts to the budget: PQClaimOwned bumps it past.
		items, _, _, err := batchDB.DBGet(context.Background(), &db.BatchQuery{BaseQuery: db.BaseQuery{IDs: []string{id}}}, true, 0, 1)
		if err != nil || len(items) != 1 {
			t.Fatalf("DBGet: %v", err)
		}
		items[0].RecoveryAttempts = maxRecoveryAttempts
		if err := batchDB.DBUpdate(context.Background(), items[0], nil); err != nil {
			t.Fatalf("DBUpdate: %v", err)
		}
		createJobDir(t, p, id, "tenant-1")

		ctx := testLoggerCtx(t)
		if err := p.recoverOwnedJobs(ctx); err != nil {
			t.Fatalf("recoverOwnedJobs: %v", err)
		}

		items, _, _, err = batchDB.DBGet(context.Background(), &db.BatchQuery{BaseQuery: db.BaseQuery{IDs: []string{id}}}, true, 0, 1)
		if err != nil || len(items) != 1 {
			t.Fatalf("DBGet: %v", err)
		}
		var info openai.BatchStatusInfo
		if err := json.Unmarshal(items[0].Status, &info); err != nil {
			t.Fatalf("unmarshal status: %v", err)
		}
		if info.Status != openai.BatchStatusFailed {
			t.Errorf("job past its recovery budget should be failed, got %s", info.Status)
		}
	})

	t.Run("resumable job is requeued for the polling loop", func(t *testing.T) {
		workDir := t.TempDir()
		p, batchDB, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)

		const id = "resumable-1"
		seedResumableDBJobWithStatus(t, batchDB, id, "tenant-1", openai.BatchStatusInProgress, nil)
		setProcessorID(t, batchDB, id, p.processorID)

		if err := p.recoverOwnedJobs(testLoggerCtx(t)); err != nil {
			t.Fatalf("recoverOwnedJobs: %v", err)
		}
		// The resumable row is handed back through the fenced requeue, not
		// the priority queue, and stays non-terminal for the dequeue to claim.
		if spyQueue.EnqueueCalls() != 0 {
			t.Fatalf("resumable job was re-enqueued %d times", spyQueue.EnqueueCalls())
		}
		if got := getDBJobStatus(t, batchDB, id); got != openai.BatchStatusInProgress {
			t.Fatalf("resumable job was terminalized or reset: %s", got)
		}
	})

	t.Run("resumable requeue does not prevent legacy recovery", func(t *testing.T) {
		workDir := t.TempDir()
		p, batchDB, spyQueue := newRecoveryTestProcessorWithQueryFilter(t, workDir)

		seedDBJobWithStatus(t, batchDB, "legacy-1", "tenant-1", openai.BatchStatusValidating, nil)
		seedResumableDBJobWithStatus(t, batchDB, "resumable-1", "tenant-1", openai.BatchStatusInProgress, nil)
		for _, id := range []string{"legacy-1", "resumable-1"} {
			setProcessorID(t, batchDB, id, p.processorID)
			createJobDir(t, p, id, "tenant-1")
		}

		if err := p.recoverOwnedJobs(testLoggerCtx(t)); err != nil {
			t.Fatalf("recoverOwnedJobs: %v", err)
		}
		if spyQueue.EnqueueCalls() != 1 {
			t.Fatalf("legacy job was not recovered exactly once: %d enqueue calls", spyQueue.EnqueueCalls())
		}
	})
}

// setProcessorID updates a stored BatchItem's ProcessorID in the mock DB.
func setProcessorID(t *testing.T, dbClient *mockdb.MockDBClient[db.BatchItem, db.BatchQuery], jobID, processorID string) {
	t.Helper()
	items, _, _, err := dbClient.DBGet(context.Background(),
		&db.BatchQuery{BaseQuery: db.BaseQuery{IDs: []string{jobID}}},
		true, 0, 1)
	if err != nil || len(items) == 0 {
		t.Fatalf("setProcessorID: failed to get job %s: %v", jobID, err)
	}
	items[0].ProcessorID = processorID
	if err := dbClient.DBUpdate(context.Background(), items[0], nil); err != nil {
		t.Fatalf("setProcessorID: failed to update job %s: %v", jobID, err)
	}
}

// failOnGetDB is a minimal mock that returns an error on DBGet.
type failOnGetDB struct {
	err error
}

func (f *failOnGetDB) DBStore(_ context.Context, _ *db.BatchItem) error { return nil }
func (f *failOnGetDB) DBGet(_ context.Context, _ *db.BatchQuery, _ bool, _, _ int) ([]*db.BatchItem, int, bool, error) {
	return nil, 0, false, f.err
}
func (f *failOnGetDB) DBUpdate(_ context.Context, _ *db.BatchItem, _ []byte) error { return nil }
func (f *failOnGetDB) DBUpdateProgress(_ context.Context, _ string, _ int64, _ []byte) error {
	return nil
}
func (f *failOnGetDB) DBDelete(_ context.Context, _ []string) ([]string, error) { return nil, nil }
func (f *failOnGetDB) Close() error                                             { return nil }
func (f *failOnGetDB) GetContext(_ context.Context, _ time.Duration) (context.Context, context.CancelFunc) {
	return context.Background(), func() {}
}

func TestRecoverJob_Validating_ReEnqueues(t *testing.T) {
	workDir := t.TempDir()
	p, dbClient, spyQueue := newRecoveryTestProcessor(t, workDir)

	jobID := "job-validating"
	tenantID := "tenant-1"

	seedDBJobWithStatus(t, dbClient, jobID, tenantID, openai.BatchStatusValidating, nil)

	createJobDir(t, p, jobID, tenantID)

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob: %v", err)
	}

	if spyQueue.EnqueueCalls() != 1 {
		t.Errorf("expected 1 enqueue call, got %d", spyQueue.EnqueueCalls())
	}

	assertJobDirRemoved(t, p, jobID, tenantID)
}

func TestRecoverJob_Validating_ReEnqueuesWithExactTaggedSLO(t *testing.T) {
	workDir := t.TempDir()
	p, dbClient, spyQueue := newRecoveryTestProcessor(t, workDir)

	jobID := "job-validating-precise-slo"
	tenantID := "tenant-1"
	wantSLO := time.UnixMicro(time.Now().UTC().Add(24*time.Hour).UnixMicro() + 321).UTC()

	seedDBJobWithStatusAndSLO(t, dbClient, jobID, tenantID, openai.BatchStatusValidating, nil, wantSLO)
	createJobDir(t, p, jobID, tenantID)

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob: %v", err)
	}

	tasks, err := spyQueue.PQDequeue(ctx, 0, 1)
	if err != nil {
		t.Fatalf("PQDequeue: %v", err)
	}
	if len(tasks) != 1 {
		t.Fatalf("expected 1 re-enqueued task, got %d", len(tasks))
	}
	if !tasks[0].SLO.Equal(wantSLO) {
		t.Fatalf("re-enqueued SLO = %v, want %v", tasks[0].SLO, wantSLO)
	}

	assertJobDirRemoved(t, p, jobID, tenantID)
}

func TestRecoverJob_Validating_ExpiredSLO_MarksExpiredWithoutEnqueue(t *testing.T) {
	workDir := t.TempDir()
	p, dbClient, spyQueue := newRecoveryTestProcessor(t, workDir)

	jobID := "job-validating-expired"
	tenantID := "tenant-1"
	expiredSLO := time.Now().UTC().Add(-1 * time.Minute)

	seedDBJobWithStatusAndSLO(t, dbClient, jobID, tenantID, openai.BatchStatusValidating, nil, expiredSLO)
	createJobDir(t, p, jobID, tenantID)

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob: %v", err)
	}

	status := getDBJobStatus(t, dbClient, jobID)
	if status != openai.BatchStatusExpired {
		t.Fatalf("expected expired, got %s", status)
	}

	if spyQueue.EnqueueCalls() != 0 {
		t.Fatalf("expected 0 enqueue calls, got %d", spyQueue.EnqueueCalls())
	}

	assertJobDirRemoved(t, p, jobID, tenantID)
}

func TestRecoverJob_Validating_MissingSLO_FallsBackToFailed(t *testing.T) {
	workDir := t.TempDir()
	p, dbClient, spyQueue := newRecoveryTestProcessor(t, workDir)

	jobID := "job-validating-missing-slo"
	tenantID := "tenant-1"

	statusInfo := openai.BatchStatusInfo{Status: openai.BatchStatusValidating}
	statusBytes, _ := json.Marshal(statusInfo)
	specInfo := openai.BatchSpec{
		InputFileID:      "file-input-1",
		Endpoint:         "/v1/chat/completions",
		CompletionWindow: "24h",
	}
	specBytes, _ := json.Marshal(specInfo)

	item := &db.BatchItem{
		BaseIndexes: db.BaseIndexes{
			ID:       jobID,
			TenantID: tenantID,
			Tags:     db.Tags{},
		},
		BaseContents: db.BaseContents{
			Status: statusBytes,
			Spec:   specBytes,
		},
	}
	if err := dbClient.DBStore(context.Background(), item); err != nil {
		t.Fatalf("DBStore: %v", err)
	}

	createJobDir(t, p, jobID, tenantID)

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob: %v", err)
	}

	status := getDBJobStatus(t, dbClient, jobID)
	if status != openai.BatchStatusFailed {
		t.Fatalf("expected failed, got %s", status)
	}

	if spyQueue.EnqueueCalls() != 0 {
		t.Fatalf("expected 0 enqueue calls, got %d", spyQueue.EnqueueCalls())
	}

	assertJobDirRemoved(t, p, jobID, tenantID)
}

func TestRecoverJob_TerminalStatus_CleansUp(t *testing.T) {
	workDir := t.TempDir()
	p, dbClient, spyQueue := newRecoveryTestProcessor(t, workDir)

	jobID := "job-completed"
	tenantID := "tenant-1"

	seedDBJobWithStatus(t, dbClient, jobID, tenantID, openai.BatchStatusCompleted, nil)

	createJobDir(t, p, jobID, tenantID)

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob: %v", err)
	}

	if spyQueue.EnqueueCalls() != 0 {
		t.Errorf("expected 0 enqueue calls for terminal job, got %d", spyQueue.EnqueueCalls())
	}

	assertJobDirRemoved(t, p, jobID, tenantID)
}

func TestRecoverJob_NotInDB_CleansUp(t *testing.T) {
	workDir := t.TempDir()
	p, _, spyQueue := newRecoveryTestProcessor(t, workDir)

	jobID := "job-not-in-db"
	tenantDir := filepath.Join(workDir, "t-somehash", jobsDirName, jobID)
	if err := os.MkdirAll(tenantDir, 0o755); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob: %v", err)
	}

	if spyQueue.EnqueueCalls() != 0 {
		t.Errorf("expected 0 enqueue calls, got %d", spyQueue.EnqueueCalls())
	}

	if _, err := os.Stat(tenantDir); !os.IsNotExist(err) {
		t.Errorf("expected stale directory to be removed: %s", tenantDir)
	}
}

// ---------------------------------------------------------------------------
// Fallback path tests — verify recoverWithFailed is invoked on failures
// ---------------------------------------------------------------------------

// failOnNthBatchDB wraps a BatchDBClient and fails DBUpdate on the nth call only.
// All other calls are delegated to the inner client.
type failOnNthBatchDB struct {
	db.BatchProgressDBClient
	mu      sync.Mutex
	callN   int
	failOn  int // 1-based: which call number to fail
	failErr error
}

func (f *failOnNthBatchDB) DBUpdate(ctx context.Context, item *db.BatchItem, expectedStatus []byte) error {
	f.mu.Lock()
	f.callN++
	n := f.callN
	f.mu.Unlock()
	if n == f.failOn {
		return f.failErr
	}
	return f.BatchProgressDBClient.DBUpdate(ctx, item, expectedStatus)
}

// failPQ wraps a BatchPriorityQueueClient and always fails PQEnqueue.
type failPQ struct {
	db.BatchPriorityQueueClient
	err error
}

func (f *failPQ) PQEnqueue(_ context.Context, _ *db.BatchJobPriority) error {
	return f.err
}

// alwaysFailUpdateDB wraps a BatchDBClient where every DBUpdate fails.

func TestRecoverJob_Validating_EnqueueFails_FallsBackToFailed(t *testing.T) {
	workDir := t.TempDir()

	batchDB := newMockBatchDBClient()
	pq := &failPQ{
		BatchPriorityQueueClient: mockdb.NewMockBatchPriorityQueueClient(),
		err:                      errors.New("enqueue failed"),
	}

	cfg := config.NewConfig()
	cfg.WorkDir = workDir

	p, err := NewProcessor(cfg, &clientset.Clientset{
		BatchDB:         batchDB,
		BatchProgressDB: batchDB,
		FileDB:          newMockFileDBClient(),
		File:            mockfiles.NewMockBatchFilesClient(t.TempDir()),
		Queue:           pq,
		Event:           mockdb.NewMockBatchEventChannelClient(),
		Inference:       inference.NewSingleClientResolver(&fakeInferenceClient{}),
		Resumable:       mockdb.NewMockResumableStore(),
	}, "test-processor", testLogger(t))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	p.poller = NewPoller(pq, batchDB)
	p.updater = NewStatusUpdater(batchDB)

	jobID := "job-validating-enq-fail"
	tenantID := "tenant-1"

	seedDBJobWithStatus(t, batchDB, jobID, tenantID, openai.BatchStatusValidating, nil)
	createJobDir(t, p, jobID, tenantID)

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob should succeed via fallback, got: %v", err)
	}

	// enqueue failed → recoverWithFailed → should be failed now
	status := getDBJobStatus(t, batchDB, jobID)
	if status != openai.BatchStatusFailed {
		t.Errorf("expected failed after enqueue failure fallback, got %s", status)
	}

	assertJobDirRemoved(t, p, jobID, tenantID)
}

// -- Concurrency tests --

// slowBatchDBClient wraps a BatchDBClient and adds a per-DBGet delay
// while tracking peak concurrency to verify parallel execution.
type slowBatchDBClient struct {
	db.BatchProgressDBClient
	delay     time.Duration
	mu        sync.Mutex
	active    int
	maxActive int
}

func (s *slowBatchDBClient) DBGet(ctx context.Context, query *db.BatchQuery, includeStatic bool, start, limit int) ([]*db.BatchItem, int, bool, error) {
	s.mu.Lock()
	s.active++
	if s.active > s.maxActive {
		s.maxActive = s.active
	}
	s.mu.Unlock()

	time.Sleep(s.delay)

	s.mu.Lock()
	s.active--
	s.mu.Unlock()

	return s.BatchProgressDBClient.DBGet(ctx, query, includeStatic, start, limit)
}

func (s *slowBatchDBClient) peakConcurrency() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.maxActive
}

func TestRecoverOwnedJobs_RunsConcurrently(t *testing.T) {
	workDir := t.TempDir()

	innerDB := newMockBatchDBClient()
	slowDB := &slowBatchDBClient{
		BatchProgressDBClient: innerDB,
		delay:                 50 * time.Millisecond,
	}
	pq := mockdb.NewMockBatchPriorityQueueClient()
	pq.OnClaimOwned = mockClaimOwned(innerDB, "test-processor")

	cfg := config.NewConfig()
	cfg.WorkDir = workDir
	cfg.Concurrency.Recovery = 5

	p, err := NewProcessor(cfg, &clientset.Clientset{
		BatchDB:         slowDB,
		BatchProgressDB: slowDB,
		FileDB:          newMockFileDBClient(),
		File:            mockfiles.NewMockBatchFilesClient(t.TempDir()),
		Queue:           pq,
		Event:           mockdb.NewMockBatchEventChannelClient(),
		Inference:       inference.NewSingleClientResolver(&fakeInferenceClient{}),
		Resumable:       mockdb.NewMockResumableStore(),
	}, "test-processor", testLogger(t))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	p.poller = NewPoller(pq, slowDB)
	p.updater = NewStatusUpdater(slowDB)

	// Create 5 owned cancelling jobs; each recovery does one DB lookup.
	numJobs := 5
	tenantID := "tenant-conc"
	for i := 0; i < numJobs; i++ {
		jobID := fmt.Sprintf("job-conc-%d", i)
		seedDBJobWithStatus(t, innerDB, jobID, tenantID, openai.BatchStatusCancelling, nil)
		// Set processor_id so recoverOwnedJobs finds them.
		items, _, _, _ := innerDB.DBGet(context.Background(),
			&db.BatchQuery{BaseQuery: db.BaseQuery{IDs: []string{jobID}}}, true, 0, 1)
		items[0].ProcessorID = p.processorID
		_ = innerDB.DBUpdate(context.Background(), items[0], nil)
		createJobDir(t, p, jobID, tenantID)
	}

	ctx := testLoggerCtx(t)
	if err := p.recoverOwnedJobs(ctx); err != nil {
		t.Fatalf("recoverOwnedJobs: %v", err)
	}

	// With concurrency=5 and 5 jobs at 50ms delay each, parallel should
	// complete in ~50ms. Sequential would take ~250ms.
	// Assert peak concurrency to verify parallel execution deterministically.
	if peak := slowDB.peakConcurrency(); peak < 2 {
		t.Errorf("expected peak concurrency >= 2, got %d (recovery ran sequentially)", peak)
	}
	t.Logf("peak recovery concurrency: %d", slowDB.peakConcurrency())

	// All directories should have been cleaned up.
	for i := 0; i < numJobs; i++ {
		jobID := fmt.Sprintf("job-conc-%d", i)
		assertJobDirRemoved(t, p, jobID, tenantID)
	}
}

// ---------------------------------------------------------------------------
// recoverExpired success path — verify partial file IDs are recorded in DB
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Router fallback tests — verify recoverJob routes errors through
// recoverWithFailed and preserves fileIDs from the recoveryResult.
// ---------------------------------------------------------------------------

func TestRecoverJob_ExpiredWriteFails_FallbackToFailed(t *testing.T) {
	workDir := t.TempDir()

	innerDB := newMockBatchDBClient()
	failDB := &failOnNthBatchDB{
		BatchProgressDBClient: innerDB,
		failOn:                1,
		failErr:               errors.New("expired write failed"),
	}
	pq := mockdb.NewMockBatchPriorityQueueClient()

	cfg := config.NewConfig()
	cfg.WorkDir = workDir

	p, err := NewProcessor(cfg, &clientset.Clientset{
		BatchDB:         failDB,
		BatchProgressDB: failDB,
		FileDB:          newMockFileDBClient(),
		File:            mockfiles.NewMockBatchFilesClient(t.TempDir()),
		Queue:           pq,
		Event:           mockdb.NewMockBatchEventChannelClient(),
		Inference:       inference.NewSingleClientResolver(&fakeInferenceClient{}),
		Resumable:       mockdb.NewMockResumableStore(),
	}, "test-processor", testLogger(t))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	p.poller = NewPoller(pq, failDB)
	p.updater = NewStatusUpdater(failDB)

	jobID := "job-expired-fallback"
	tenantID := "tenant-1"
	expiredSLO := time.Now().UTC().Add(-1 * time.Minute)

	seedDBJobWithStatusAndSLO(t, innerDB, jobID, tenantID, openai.BatchStatusValidating, nil, expiredSLO)
	createJobDir(t, p, jobID, tenantID)

	ctx := testLoggerCtx(t)
	if err := p.recoverJob(ctx, jobID); err != nil {
		t.Fatalf("recoverJob should succeed via fallback, got: %v", err)
	}

	status := getDBJobStatus(t, innerDB, jobID)
	if status != openai.BatchStatusFailed {
		t.Fatalf("expected failed after expired write failure fallback, got %s", status)
	}

	assertJobDirRemoved(t, p, jobID, tenantID)
}

type reEnqueueDB struct {
	db.BatchProgressDBClient
	failNextRead bool
	conflicts    int
}

func (d *reEnqueueDB) DBGet(ctx context.Context, q *db.BatchQuery, static bool, start, limit int) ([]*db.BatchItem, int, bool, error) {
	if d.failNextRead {
		d.failNextRead = false
		return nil, 0, false, errors.New("verification read failed")
	}
	return d.BatchProgressDBClient.DBGet(ctx, q, static, start, limit)
}

func (d *reEnqueueDB) DBUpdate(ctx context.Context, item *db.BatchItem, expected []byte) error {
	err := d.BatchProgressDBClient.DBUpdate(ctx, item, expected)
	if errors.Is(err, db.ErrConflict) {
		d.conflicts++
	}
	return err
}

type lostReplyPQ struct {
	db.BatchPriorityQueueClient
	calls   int
	enqueue func() error
}

func (q *lostReplyPQ) PQEnqueue(_ context.Context, task *db.BatchJobPriority) error {
	q.calls++
	if task.ProcessorID == "" {
		return errors.New("empty processor ID")
	}
	return q.enqueue()
}

func TestRecoverJob_ReEnqueueLostReply(t *testing.T) {
	const jobID, tenantID = "lost-reply", "tenant-1"
	for _, tc := range []struct {
		name                              string
		commit, dequeue, failRead, cancel bool
		wantStatus                        openai.BatchStatus
		wantOwner                         string
		wantEpoch                         int64
		wantConflicts                     int
	}{
		{name: "committed_reply_lost_stays_validating", commit: true,
			wantStatus: openai.BatchStatusValidating, wantEpoch: 4},
		{name: "committed_reply_lost_already_dequeued_by_other_processor", commit: true, dequeue: true,
			wantStatus: openai.BatchStatusInProgress, wantOwner: "other-processor", wantEpoch: 5},
		{name: "retry_rejects_new_epoch_same_owner", commit: true, dequeue: true, failRead: true,
			wantStatus: openai.BatchStatusInProgress, wantOwner: "test-processor", wantEpoch: 5, wantConflicts: 1},
		{name: "committed_reply_lost_and_verify_read_fails_retry_preserves_batch", commit: true, failRead: true,
			wantStatus: openai.BatchStatusValidating, wantEpoch: 4, wantConflicts: 1},
		{name: "uncommitted_enqueue_error_falls_back_to_failed",
			wantStatus: openai.BatchStatusFailed, wantEpoch: 3},
		{name: "concurrent_cancel_conflict_still_fails_closed", cancel: true,
			wantStatus: openai.BatchStatusFailed, wantEpoch: 3, wantConflicts: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := testLoggerCtx(t)
			p, client, queue := newRecoveryTestProcessor(t, t.TempDir())
			seedDBJobWithStatus(t, client, jobID, tenantID, openai.BatchStatusValidating, nil)
			createJobDir(t, p, jobID, tenantID)
			item, err := p.poller.fetchJobItemByID(ctx, jobID)
			if err != nil || item == nil {
				t.Fatalf("read seed: %v", err)
			}
			item.ProcessorID, item.Epoch = p.processorID, 3
			store := &reEnqueueDB{BatchProgressDBClient: client}
			pq := &lostReplyPQ{BatchPriorityQueueClient: queue}
			pq.enqueue = func() error {
				// Replace the stored row without changing recovery's snapshot.
				fresh := *item
				if tc.commit {
					fresh.ProcessorID = ""
					fresh.Epoch++
				}
				if tc.dequeue {
					fresh.ProcessorID = tc.wantOwner
					fresh.Epoch++
					fresh.Status, _ = json.Marshal(openai.BatchStatusInfo{Status: openai.BatchStatusInProgress})
				}
				if tc.cancel {
					fresh.Status, _ = json.Marshal(openai.BatchStatusInfo{Status: openai.BatchStatusCancelling})
				}
				if err := client.DBStore(ctx, &fresh); err != nil {
					t.Fatal(err)
				}
				if tc.cancel {
					return db.ErrConflict
				}
				store.failNextRead = tc.failRead
				return errors.New("connection reset by peer")
			}
			p.poller = NewPoller(pq, store)
			p.updater = NewStatusUpdater(store)
			if err := p.recoverJob(ctx, jobID); err != nil {
				t.Fatalf("recoverJob: %v", err)
			}
			got, err := p.poller.fetchJobItemByID(ctx, jobID)
			if err != nil || got == nil {
				t.Fatalf("read recovered row: %v", err)
			}
			if status := p.getJobStatus(got); status != tc.wantStatus || got.Epoch != tc.wantEpoch || got.ProcessorID != tc.wantOwner {
				t.Errorf("got status=%s epoch=%d owner=%q, want %s/%d/%q", status, got.Epoch, got.ProcessorID, tc.wantStatus, tc.wantEpoch, tc.wantOwner)
			}
			if pq.calls != 1 || store.conflicts != tc.wantConflicts {
				t.Errorf("got %d enqueues and %d conflicts, want 1 and %d", pq.calls, store.conflicts, tc.wantConflicts)
			}
			assertJobDirRemoved(t, p, jobID, tenantID)
		})
	}
}

// Replay the first owner's claim only after the successor has checkpointed r1.
type delayedClaim struct {
	db.BatchPriorityQueueClient
	task *db.BatchJobPriority
	stop context.CancelFunc
}

func (q *delayedClaim) PQClaimOwned(context.Context) ([]*db.BatchJobPriority, error) {
	if q.task == nil {
		q.stop()
		return nil, nil
	}
	task := q.task
	q.task = nil
	return []*db.BatchJobPriority{task}, nil
}

func (q *delayedClaim) PQDequeue(ctx context.Context, _ time.Duration, _ int) ([]*db.BatchJobPriority, error) {
	return q.PQClaimOwned(ctx)
}

func TestDisplaced_Claim(t *testing.T) {
	for _, backend := range []string{"mock", "postgres"} {
		scenarios := []string{"startup", "exhausted", "same_owner", "poll_cancel", "poll_expire", "poll_activation"}
		for _, scenario := range scenarios {
			t.Run(backend+"/"+scenario, func(t *testing.T) {
				testDisplacedClaim(t, backend == "postgres", scenario)
			})
		}
	}
}

func testDisplacedClaim(t *testing.T, postgres bool, scenario string) {
	ctx := t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const id, tenant = "batch_handoff", "tenant-1"
	poll := strings.HasPrefix(scenario, "poll")
	status := openai.BatchStatusInProgress
	if scenario == "poll_cancel" {
		status = openai.BatchStatusCancelling
	}
	var p *Processor
	var rows db.BatchDBClient
	var queue db.BatchPriorityQueueClient
	if postgres {
		p, rows, queue, _ = setupReEnqueueRecovery(t, id, 2)
	} else {
		p, rows, _ = newRecoveryTestProcessor(t, t.TempDir())
	}
	owner, epoch := "successor", int64(5)
	if scenario == "same_owner" || scenario == "poll_activation" {
		owner = p.processorID
	}
	claim := &db.BatchJobPriority{ID: id, Epoch: 3, SLO: time.Now().Add(time.Hour)}
	if postgres {
		cfg := &postgresql.PostgreSQLConfig{Url: os.Getenv("TEST_POSTGRES_URL")}
		next, err := postgresql.NewPostgresBatchQueueClient(ctx, cfg, owner)
		must(err)
		defer func() { _ = next.Close() }()
		requeue := func(epoch int64) {
			must(queue.PQEnqueue(ctx, &db.BatchJobPriority{ID: id, ProcessorID: p.processorID,
				Epoch: epoch, ExpectedStatus: string(openai.BatchStatusValidating)}))
		}
		var tasks []*db.BatchJobPriority
		if poll {
			requeue(2)
			tasks, err = queue.PQDequeue(ctx, time.Minute, 1)
		} else {
			tasks, err = queue.PQClaimOwned(ctx)
		}
		must(err)
		claim = tasks[0]
		requeue(claim.Epoch)
		tasks, err = next.PQDequeue(ctx, time.Minute, 1)
		must(err)
		epoch = tasks[0].Epoch
	} else {
		p.resumable.(*mockdb.MockResumableStore).SeedBatch(id, owner, epoch)
		must(rows.DBStore(ctx, &db.BatchItem{
			BaseIndexes:  db.BaseIndexes{ID: id, TenantID: tenant},
			BaseContents: db.BaseContents{Spec: []byte("{}"), Status: mustJSON(t, openai.BatchStatusInfo{Status: status})},
			ProcessorID:  owner, Epoch: epoch, Resumable: true,
		}))
	}
	entries := []db.ResumableActivationEntry{pendingLineEntry(id, "r1", 0), pendingLineEntry(id, "r2", 1)}
	must(p.resumable.ActivateResumableBatch(ctx, &db.ResumableActivation{
		BatchID: id, ProcessorID: owner, Epoch: epoch, LeaseTTL: time.Minute, Entries: entries,
	}))
	files := p.files.storage.(*mockfiles.MockBatchFilesClient)
	key, digest, size := storeCheckpointedResult(t, files, tenant, id, "r1")
	won, err := p.resumable.CheckpointEntryResult(ctx, id, entries[0].RequestID, owner, epoch,
		&db.ResumableResult{Status: db.ResumableEntryCompleted, ResultKey: key, ResultSHA256: digest, ResultBytes: size})
	must(err)
	if !won {
		t.Fatal("checkpoint did not commit")
	}
	run, stop := context.WithCancel(ctx)
	defer stop()
	p.poller = NewPoller(&delayedClaim{task: claim, stop: stop}, rows)
	switch scenario {
	case "exhausted":
		claim.RecoveryAttempts = maxRecoveryAttempts + 1
	case "poll_cancel":
		if postgres {
			item, err := p.poller.fetchJobItemByID(ctx, id)
			must(err)
			must(p.updater.UpdatePersistentStatus(ctx, item, status, nil, nil))
		}
	case "poll_expire", "poll_activation":
		claim.SLO = time.Now().Add(-time.Hour)
		if scenario == "poll_activation" {
			// Replay a matching read just before activation at the same epoch.
			// Only the resumable predicate on the real UPDATE can stop expiry.
			claim.Epoch = epoch
			p.poller.db = newMockBatchDBClient()
			must(p.poller.db.DBStore(ctx, &db.BatchItem{
				BaseIndexes: db.BaseIndexes{ID: id, TenantID: tenant}, ProcessorID: owner, Epoch: epoch,
				BaseContents: db.BaseContents{Spec: []byte("{}"), Status: []byte(`{"status":"validating"}`)},
			}))
		}
	}
	if poll {
		must(p.initConcurrencyControls(testLogger(t), stop))
		must(p.runPollingLoop(run, ctx))
		p.wg.Wait()
		p.poller.db = rows
	} else {
		must(p.recoverOwnedJobs(ctx))
	}
	folder, _ := ucom.GetFolderNameByTenantID(tenant)
	check := func(stage string) {
		item, err := p.poller.fetchJobItemByID(ctx, id)
		must(err)
		got := p.getJobStatus(item)
		objects, err := files.List(ctx, folder+"/results/"+id)
		must(err)
		if got != status || item.ProcessorID != owner || item.Epoch != epoch || !item.Resumable ||
			len(objects) != 1 || objects[0].Location != folder+"/"+key {
			t.Errorf("after %s: status=%s owner=%q epoch=%d resumable=%t checkpoints=%d",
				stage, got, item.ProcessorID, item.Epoch, item.Resumable, len(objects))
		}
	}
	check("worker")
	runResultGC(t, rows, files)
	check("GC")
	if postgres && scenario == "poll_cancel" && !t.Failed() {
		// The real owner now commits and crashes before deleting its prefix.
		must(p.resumable.FinalizeResumableBatch(ctx, &db.ResumableFinalization{
			BatchID: id, ProcessorID: owner, Epoch: epoch, ExpectedStatus: string(status),
			Status: mustJSON(t, openai.BatchStatusInfo{Status: openai.BatchStatusCancelled}),
		}))
		runResultGC(t, rows, files)
		item, err := p.poller.fetchJobItemByID(ctx, id)
		must(err)
		objects, err := files.List(ctx, folder+"/results/"+id)
		if err != nil || len(objects) != 0 || item == nil || item.Expiry != 0 ||
			p.getJobStatus(item) != openai.BatchStatusCancelled {
			t.Fatalf("after terminal GC: objects=%d, item=%v, err=%v", len(objects), item, err)
		}
	}
}

func TestRecovery_ResultCleanup(t *testing.T) {
	const id, tenant = "batch_recovered", "tenant"
	for _, tc := range []struct{ start, want openai.BatchStatus }{
		{openai.BatchStatusCancelling, openai.BatchStatusFailed},
		{openai.BatchStatusValidating, openai.BatchStatusExpired},
	} {
		p, rows, _ := newRecoveryTestProcessor(t, t.TempDir())
		seedDBJobWithStatusAndSLO(t, rows, id, tenant, tc.start, nil, time.Now().Add(-time.Hour))
		files := p.files.storage.(*mockfiles.MockBatchFilesClient)
		storeCheckpointedResult(t, files, tenant, id, "r1")
		if err := p.recoverJob(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		assertJobStatus(t, rows, id, tc.want)
		folder, _ := ucom.GetFolderNameByTenantID(tenant)
		if objects, err := files.List(t.Context(), folder+"/results/"+id); err != nil || len(objects) != 0 {
			t.Fatalf("%s recovery: objects=%v, err=%v", tc.want, objects, err)
		}
	}
}
