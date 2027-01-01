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

package api

import "time"

// BatchItem is the database item type
type BatchItem struct {
	BaseIndexes
	BaseContents

	// ProcessorID identifies the processor pod that owns this job.
	// Set atomically with the status transition to in_progress during dequeue.
	// Empty when the job is queued (validating) or in a terminal state.
	ProcessorID string

	// Priority determines dequeue order (lower = higher priority).
	// Stores SLO.UnixMicro() — jobs with earlier deadlines are dequeued first.
	Priority int64

	// Epoch is a fencing token incremented on every ownership change (dequeue,
	// recovery, GC reclaim). Processor writes include WHERE epoch = N so a
	// zombie whose lease was reclaimed cannot overwrite the new owner's state.
	Epoch int64

	// BumpEpoch signals that DBUpdate should atomically increment the epoch
	// in addition to checking it. Set by the GC reconciler when reclaiming
	// an orphan — this is an ownership change (like a Raft term bump).
	BumpEpoch bool

	// RecoveryAttempts counts startup recoveries under the current ownership.
	// Reset on dequeue, incremented by PQClaimOwned.
	RecoveryAttempts int64

	// Resumable marks jobs whose durable manifest allows startup recovery to
	// resume work without GC resetting or terminalizing the batch.
	Resumable bool

	// OwnerLeaseExpiresAt is the resumable owner's lease deadline
	// (owner_lease_expires_at). Zero when the batch is not activated. The GC
	// reconciler evaluates it to detect a wedged owner; lease writes go
	// through the resumable store, never through DBUpdate.
	OwnerLeaseExpiresAt time.Time

	// ExpectedResumable optionally fences DBUpdate on the persisted resumable
	// value. It is a mutation precondition and is not itself persisted.
	ExpectedResumable *bool

	// PublishedSeq is the monotonic per-batch publication sequence counter
	// allocated atomically under batch_items FOR UPDATE.
	PublishedSeq int64
	// ResultsRetentionSeconds is the fixed post-terminalization retention
	// duration for opted-in partial results (0 when not opted in).
	ResultsRetentionSeconds int64
	// ResultsExpiresAt is the Unix timestamp (seconds, DB clock) when retained
	// partial results expire; 0 while non-terminal or not opted in.
	ResultsExpiresAt int64
	// ResultsPurgedAt is the Unix timestamp (seconds, DB clock) when GC
	// finished deleting retained result objects and batch_entries; 0 until purged.
	ResultsPurgedAt int64
}

// BatchQuery specifies parameters for retrieving batches from the database.
type BatchQuery struct {
	BaseQuery
	NonTerminal    bool
	ProcessorID    string
	HasProcessorID bool // filter for processor_id IS NOT NULL (owned jobs)
	ResultsExpired bool // filter for terminal batches whose retained partial results expired and are unpurged
}

// BatchDBClient is the typed database client for batch objects.
type BatchDBClient = DBClient[BatchItem, BatchQuery]
