package worker

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/go-logr/logr"
	db "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	mockdb "github.com/llm-d/llm-d-batch-gateway/internal/database/mock"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/clientset"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/semaphore"
	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

func TestClientsetFields_Assigned(t *testing.T) {
	cs := validProcessorClients(t)
	if cs.BatchDB == nil || cs.BatchProgressDB == nil || cs.FileDB == nil || cs.File == nil || cs.Queue == nil || cs.Event == nil || cs.Inference == nil {
		t.Fatalf("expected all clients to be assigned")
	}
}

func TestNewProcessor_RequiresProgressClient(t *testing.T) {
	clients := validProcessorClients(t)
	clients.BatchProgressDB = nil
	p, err := NewProcessor(config.NewConfig(), clients, "test-pod", testLogger(t))
	if err != nil {
		t.Fatalf("NewProcessor: %v", err)
	}
	if err := p.validate(); err == nil {
		t.Fatal("expected validation error when progress DB client is missing")
	}
}

func TestValidate_InferenceClientRequired(t *testing.T) {
	t.Run("rejects when neither sync nor async inference is set", func(t *testing.T) {
		cs := validProcessorClients(t)
		cs.Inference = nil
		cs.AsyncInference = nil
		p := mustNewProcessor(t, config.NewConfig(), cs)

		if err := p.validate(); err == nil {
			t.Fatal("expected validation error when both inference clients are nil")
		}
	})

	t.Run("accepts sync inference only", func(t *testing.T) {
		cs := validProcessorClients(t)
		cs.AsyncInference = nil
		p := mustNewProcessor(t, config.NewConfig(), cs)

		if err := p.validate(); err != nil {
			t.Fatalf("unexpected validation error: %v", err)
		}
	})

	t.Run("accepts async inference only", func(t *testing.T) {
		cs := validProcessorClients(t)
		cs.Inference = nil
		cs.AsyncInference = &inference.AsyncGatewayResolver{}
		cs.Resumable = mockdb.NewMockResumableStore()
		p := mustNewProcessor(t, config.NewConfig(), cs)

		if err := p.validate(); err != nil {
			t.Fatalf("unexpected validation error: %v", err)
		}
	})

	t.Run("rejects inference without resumable store", func(t *testing.T) {
		cs := validProcessorClients(t)
		cs.Resumable = nil
		if _, err := NewProcessor(config.NewConfig(), cs, "test-pod", testLogger(t)); err == nil {
			t.Fatal("expected constructor error without a resumable store")
		}
	})
}

func TestNewProcessor_InvalidNumWorkers(t *testing.T) {
	cfg := config.NewConfig()
	cfg.NumWorkers = 0
	_, err := NewProcessor(cfg, &clientset.Clientset{}, "test-pod", testLogger(t))
	if err == nil {
		t.Fatalf("expected error for NumWorkers=0")
	}
}

func TestNewProcessor_InvalidGlobalConcurrency(t *testing.T) {
	cfg := config.NewConfig()
	cfg.Concurrency.Global = -1
	_, err := NewProcessor(cfg, &clientset.Clientset{}, "test-pod", testLogger(t))
	if err == nil {
		t.Fatalf("expected error for concurrency.global=-1")
	}
}

func TestInitConcurrencyControls_CapsWorkersByInputDiskBudget(t *testing.T) {
	cfg := config.NewConfig()
	cfg.NumWorkers = 20
	cfg.WorkDirSizeLimit = "10Gi"
	cfg.InputFileDiskBudgetPercent = 10

	p := mustNewProcessor(t, cfg, validProcessorClients(t))
	if err := p.initConcurrencyControls(logr.Discard(), func() {}); err != nil {
		t.Fatalf("initConcurrencyControls() error = %v", err)
	}

	for range 5 {
		if !p.tokens.TryAcquire() {
			t.Fatal("worker token unavailable before the input-disk cap")
		}
	}
	if p.tokens.TryAcquire() {
		t.Fatal("worker token available beyond the input-disk cap")
	}
}

func TestProcessorPrepare_ReturnsValidationError(t *testing.T) {
	cfg := config.NewConfig()
	clients := validProcessorClients(t)
	clients.Event = nil
	p := mustNewProcessor(t, cfg, clients)

	if err := p.prepare(context.Background()); err == nil {
		t.Fatalf("expected validation error")
	}
}

func TestProcessorRun_ContextCanceled_ReturnsNil(t *testing.T) {
	cfg := config.NewConfig()
	cfg.PollInterval = 5 * time.Millisecond
	clients := validProcessorClients(t)
	p := mustNewProcessor(t, cfg, clients)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := p.Run(ctx, nil); err != nil {
		t.Fatalf("expected nil on canceled context run, got %v", err)
	}
}

func TestProcessorRun_RecoveryFailureReturnsBeforeReady(t *testing.T) {
	clients := validProcessorClients(t)
	claimErr := errors.New("claim failed")
	queue := clients.Queue.(*mockdb.MockBatchPriorityQueueClient)
	queue.OnClaimOwned = func(context.Context) ([]*db.BatchJobPriority, error) {
		return nil, claimErr
	}
	p := mustNewProcessor(t, config.NewConfig(), clients)
	ready := false

	err := p.Run(context.Background(), func() { ready = true })
	if !errors.Is(err, claimErr) {
		t.Fatalf("expected recovery error, got %v", err)
	}
	if ready {
		t.Fatal("processor became ready after startup recovery failed")
	}
}

func TestProcessorStop_DoneAndContextPaths(t *testing.T) {
	cfg := config.NewConfig()
	p := mustNewProcessor(t, cfg, validProcessorClients(t))

	// done path
	p.Stop(context.Background())

	// context-done path
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	p.Stop(ctx)
}

func TestSemaphoreGuard_CancelsPollingContext(t *testing.T) {
	pollingCtx, stopAccepting := context.WithCancel(context.Background())
	defer stopAccepting()

	sem, err := semaphore.New(1, func() { stopAccepting() })
	if err != nil {
		t.Fatalf("failed to create semaphore: %v", err)
	}

	// Simulate a double-release (no prior Acquire).
	sem.Release()

	// pollingCtx should be cancelled by the guard callback.
	select {
	case <-pollingCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("pollingCtx should have been cancelled by the semaphore guard")
	}
}

func TestSemaphoreGuard_JobBaseCtxSurvives(t *testing.T) {
	parentCtx := context.Background()
	pollingCtx, stopAccepting := context.WithCancel(parentCtx)
	defer stopAccepting()

	sem, err := semaphore.New(1, func() { stopAccepting() })
	if err != nil {
		t.Fatalf("failed to create semaphore: %v", err)
	}

	// Trigger guard — polling context dies, but parentCtx (job base) stays alive.
	sem.Release()

	select {
	case <-pollingCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("pollingCtx should have been cancelled")
	}

	if parentCtx.Err() != nil {
		t.Fatal("parentCtx (job base) must NOT be cancelled when the semaphore guard fires")
	}
}

func TestProcessorTokenHelpers(t *testing.T) {
	cfg := config.NewConfig()
	cfg.NumWorkers = 1
	cfg.PollInterval = 5 * time.Millisecond
	p := mustNewProcessor(t, cfg, validProcessorClients(t))

	if !p.acquire(context.Background()) {
		t.Fatalf("expected acquire true")
	}
	p.releaseForNextPoll()

	if !p.acquire(context.Background()) {
		t.Fatalf("expected acquire true second time")
	}
	p.release()

	if !p.acquire(context.Background()) {
		t.Fatalf("expected acquire before releaseAndWaitPollInterval")
	}
	if !p.releaseAndWaitPollInterval(context.Background()) {
		t.Fatalf("expected wait true with active context")
	}

	if !p.acquire(context.Background()) {
		t.Fatalf("expected acquire before canceled releaseAndWaitPollInterval")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if p.releaseAndWaitPollInterval(ctx) {
		t.Fatalf("expected false when context canceled")
	}
}

// TestNextTask_ReclaimsAfterFailedDequeue checks when the polling loop looks for
// jobs that a failed dequeue may have claimed.
func TestNextTask_ReclaimsAfterFailedDequeue(t *testing.T) {
	ctx := testLoggerCtx(t)
	mockPQ := mockdb.NewMockBatchPriorityQueueClient()
	pq := &pqSpy{inner: mockPQ}
	p := mustNewProcessor(t, config.NewConfig(), &clientset.Clientset{BatchDB: newMockBatchDBClient(), Queue: pq})
	p.running.Store(&db.BatchJobPriority{ID: "running"}, struct{}{})

	reclaims := 0
	var reclaimed []*db.BatchJobPriority
	var reclaimErr error
	mockPQ.OnReclaimUnstarted = func(_ context.Context, running []string) ([]*db.BatchJobPriority, error) {
		reclaims++
		if !slices.Equal(running, []string{"running"}) {
			t.Errorf("running = %v, want [running]", running)
		}
		return reclaimed, reclaimErr
	}
	next := func(wantID string, wantReclaimed bool, wantReclaims int) {
		t.Helper()
		task, fromReclaim := p.nextTask(ctx)
		id := ""
		if task != nil {
			id = task.ID
		}
		if id != wantID || fromReclaim != wantReclaimed || reclaims != wantReclaims {
			t.Fatalf("nextTask = (%q, %v) after %d reclaims, want (%q, %v) after %d",
				id, fromReclaim, reclaims, wantID, wantReclaimed, wantReclaims)
		}
	}
	enqueue := func(id string) {
		t.Helper()
		if err := mockPQ.PQEnqueue(ctx, &db.BatchJobPriority{ID: id}); err != nil {
			t.Fatalf("PQEnqueue: %v", err)
		}
	}

	// Nothing failed: the queue is read, and nothing is reclaimed.
	next("", false, 0)

	// The dequeue fails. The next polls return every reclaimed job, then the queue.
	pq.dequeueErr = errors.New("connection reset by peer")
	next("", false, 0)
	pq.dequeueErr = nil
	reclaimed = []*db.BatchJobPriority{{ID: "lost-1"}, {ID: "lost-2"}}
	enqueue("queued-1")
	next("lost-1", true, 1)
	next("lost-2", true, 1)
	next("queued-1", false, 1)

	// A failed reclaim does not stop the queue, and it is tried again.
	pq.dequeueErr = errors.New("connection reset by peer")
	next("", false, 1)
	pq.dequeueErr = nil
	reclaimErr = errors.New("connection reset by peer")
	enqueue("queued-2")
	next("queued-2", false, 2)
	reclaimed, reclaimErr = nil, nil
	next("", false, 3)
	next("", false, 3)
}
