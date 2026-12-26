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

// this file contains the status updater logic for the processor
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/go-logr/logr"
	db "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/batch_utils"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	batch_types "github.com/llm-d/llm-d-batch-gateway/internal/shared/types"

	"github.com/llm-d/llm-d-batch-gateway/internal/util/logging"
)

type StatusUpdater struct {
	db db.BatchProgressDBClient
}

func NewStatusUpdater(db db.BatchProgressDBClient) *StatusUpdater {
	return &StatusUpdater{
		db: db,
	}
}

func (s *StatusUpdater) validate() error {
	if s.db == nil {
		return fmt.Errorf("database client is missing")
	}
	return nil
}

// UpdateProgressCounts updates the in-flight request counts directly in the
// database, fenced by the job's epoch so a fenced-out processor incarnation
// cannot overwrite the current owner's counts.
func (s *StatusUpdater) UpdateProgressCounts(
	ctx context.Context,
	jobID string,
	epoch int64,
	requestCounts *openai.BatchRequestCounts,
) error {
	if requestCounts == nil {
		return fmt.Errorf("requestCounts is nil")
	}

	countsJSON, err := json.Marshal(requestCounts)
	if err != nil {
		return fmt.Errorf("marshal request counts: %w", err)
	}
	return s.db.DBUpdateProgress(ctx, jobID, epoch, countsJSON)
}

// CheckJobStatus returns the job's lifecycle status while epoch still owns
// the job. It applies the same fence as UpdateProgressCounts with a read
// instead of a write: a missing row, another epoch or a terminal status
// returns db.ErrConflict.
func (s *StatusUpdater) CheckJobStatus(ctx context.Context, jobID string, epoch int64) (openai.BatchStatus, error) {
	items, _, _, err := s.db.DBGet(ctx,
		&db.BatchQuery{
			BaseQuery: db.BaseQuery{IDs: []string{jobID}},
		},
		false, 0, 1)
	if err != nil {
		return "", err
	}
	if len(items) == 0 || items[0].Epoch != epoch {
		return "", fmt.Errorf("CheckJobStatus: %w", db.ErrConflict)
	}

	var info openai.BatchStatusInfo
	if err := json.Unmarshal(items[0].Status, &info); err != nil {
		return "", fmt.Errorf("unmarshal job status: %w", err)
	}
	if info.Status.IsTerminal() {
		return "", fmt.Errorf("CheckJobStatus: %w", db.ErrConflict)
	}
	return info.Status, nil
}

// maxTransitionAttempts bounds the read/CAS loop of TransitionPersistentStatus.
const maxTransitionAttempts = 3

// TransitionPersistentStatus writes newStatus only while the persisted row is
// still owned at dbJob.Epoch and in fromStatus. The write is a CAS on the
// row's current status document, the same fence the API server's cancel
// takes, so a concurrent cancelling write cannot be overwritten: whichever
// transition lands second sees a changed row. A row already in newStatus (a
// re-run of the same transition) is left as is. counts, when non-nil, replace
// the document's request counts, as in UpdatePersistentStatus. dbJob.Status is
// refreshed from the row either way.
//
// It returns the row's lifecycle status. A row owned by another epoch, or in
// any status other than fromStatus or newStatus, is not written and returns
// db.ErrConflict, together with that status when the row is still owned.
func (s *StatusUpdater) TransitionPersistentStatus(
	ctx context.Context,
	dbJob *db.BatchItem,
	fromStatus, newStatus openai.BatchStatus,
	counts *openai.BatchRequestCounts,
) (openai.BatchStatus, error) {
	if dbJob == nil {
		return "", fmt.Errorf("dbJob is nil")
	}
	for attempt := 1; ; attempt++ {
		items, _, _, err := s.db.DBGet(ctx,
			&db.BatchQuery{
				BaseQuery: db.BaseQuery{IDs: []string{dbJob.ID}},
			},
			false, 0, 1)
		if err != nil {
			return "", err
		}
		if len(items) == 0 || items[0].Epoch != dbJob.Epoch {
			return "", fmt.Errorf("TransitionPersistentStatus: %w", db.ErrConflict)
		}
		row := items[0]

		var info openai.BatchStatusInfo
		if err := json.Unmarshal(row.Status, &info); err != nil {
			return "", fmt.Errorf("unmarshal job status: %w", err)
		}
		dbJob.Status = row.Status
		switch info.Status {
		case newStatus:
			return newStatus, nil
		case fromStatus:
		default:
			return info.Status, fmt.Errorf("TransitionPersistentStatus: %s is %s, not %s: %w",
				dbJob.ID, info.Status, fromStatus, db.ErrConflict)
		}

		err = s.updatePersistentStatus(ctx, dbJob, newStatus, counts, nil, row.Status)
		if err == nil {
			return newStatus, nil
		}
		if !errors.Is(err, db.ErrConflict) || attempt == maxTransitionAttempts {
			return "", err
		}
		// The row moved between the read and the CAS (a progress write or a
		// cancel): re-read it and decide again.
	}
}

// UpdatePersistentStatus writes the job status to the persistent database (e.g. PostgreSQL).
// Unlike UpdateProgressCounts, this is the authoritative, durable record of job state.
// Optional modifiers are applied to the status info before marshaling.
func (s *StatusUpdater) UpdatePersistentStatus(
	ctx context.Context,
	dbJob *db.BatchItem,
	newStatus openai.BatchStatus,
	counts *openai.BatchRequestCounts,
	slo *time.Time,
	modifiers ...func(*openai.BatchStatusInfo),
) error {
	return s.updatePersistentStatus(ctx, dbJob, newStatus, counts, slo, nil, modifiers...)
}

// BuildStatus derives the marshaled status document of one transition from
// dbJob's current status: validation, the timestamp/counts build, then the
// modifiers. It performs no write — both the row-store update path and the
// fenced resumable finalization build their documents with it, so the two
// write the same shape.
func (s *StatusUpdater) BuildStatus(
	dbJob *db.BatchItem,
	newStatus openai.BatchStatus,
	counts *openai.BatchRequestCounts,
	slo *time.Time,
	modifiers ...func(*openai.BatchStatusInfo),
) ([]byte, error) {
	if dbJob == nil {
		return nil, fmt.Errorf("dbJob is nil")
	}
	if len(dbJob.Status) == 0 {
		return nil, fmt.Errorf("dbJob.Status is empty")
	}

	var original openai.BatchStatusInfo
	if err := json.Unmarshal(dbJob.Status, &original); err != nil {
		return nil, err
	}

	// Build base status first (status, timestamps, counts), then apply modifiers
	// to set additional fields (e.g. file IDs) that aren't part of the standard transition.
	updated, err := batch_utils.BuildUpdatedStatusInfo(&original, newStatus, counts, slo)
	if err != nil {
		return nil, err
	}

	for _, fn := range modifiers {
		fn(updated)
	}

	return json.Marshal(updated)
}

func (s *StatusUpdater) updatePersistentStatus(
	ctx context.Context,
	dbJob *db.BatchItem,
	newStatus openai.BatchStatus,
	counts *openai.BatchRequestCounts,
	slo *time.Time,
	expectedStatus []byte,
	modifiers ...func(*openai.BatchStatusInfo),
) error {
	statusBytes, err := s.BuildStatus(dbJob, newStatus, counts, slo, modifiers...)
	if err != nil {
		return err
	}

	if err := s.db.DBUpdate(ctx, &db.BatchItem{
		BaseIndexes: db.BaseIndexes{
			ID: dbJob.ID,
		},
		BaseContents: db.BaseContents{
			Status: statusBytes,
		},
		Epoch:             dbJob.Epoch,
		ExpectedResumable: dbJob.ExpectedResumable,
	}, expectedStatus); err != nil {
		return err
	}

	dbJob.Status = statusBytes

	logger := logr.FromContextOrDiscard(ctx)
	logger.V(logging.INFO).Info("Batch status updated successfully", "newStatus", newStatus)
	return nil
}

// withFileIDs returns a modifier that sets output and error file IDs on the status info.
// Empty IDs are skipped (per the OpenAI batch spec, both are optional).
func withFileIDs(outputFileID, errorFileID string) func(*openai.BatchStatusInfo) {
	return func(info *openai.BatchStatusInfo) {
		if outputFileID != "" {
			s := outputFileID
			info.OutputFileID = &s
		}
		if errorFileID != "" {
			s := errorFileID
			info.ErrorFileID = &s
		}
	}
}

// withBatchErrors returns a modifier that reports cause in the errors list of
// a failed batch. An input line that failed validation is reported with its
// message, line and field. Any other cause, or nil, is reported as one generic
// batch_failed entry that leaves out the internal error text.
func withBatchErrors(cause error) func(*openai.BatchStatusInfo) {
	return func(info *openai.BatchStatusInfo) {
		batchErr := openai.BatchError{
			Code:    string(batch_types.ErrCodeBatchFailed),
			Message: "The batch failed because of a system error.",
		}
		var lineErr *inputLineError
		if errors.As(cause, &lineErr) {
			batchErr = openai.BatchError{
				Code:    "invalid_request",
				Message: lineErr.Error(),
				Line:    &lineErr.line,
			}
			if lineErr.param != "" {
				batchErr.Param = &lineErr.param
			}
		}
		info.Errors = &openai.BatchErrors{
			Object: "list",
			Data:   []openai.BatchError{batchErr},
		}
	}
}

// UpdateCompletedStatus transitions the job to completed status and records file IDs.
// Per the OpenAI batch spec, both IDs are optional: outputFileID is empty when all requests
// failed, and errorFileID is empty when no requests failed.
func (s *StatusUpdater) UpdateCompletedStatus(
	ctx context.Context,
	dbJob *db.BatchItem,
	counts *openai.BatchRequestCounts,
	outputFileID string,
	errorFileID string,
) error {
	return s.UpdatePersistentStatus(ctx, dbJob, openai.BatchStatusCompleted, counts, nil,
		withFileIDs(outputFileID, errorFileID),
	)
}

// UpdateFailedStatus transitions the job to failed status and records partial file IDs when available.
// counts may be nil when the job failed before execution (ingestion).
// The errors list gets one generic batch_failed entry; modifiers run after it
// and set further fields, such as an errors list that names the input line.
func (s *StatusUpdater) UpdateFailedStatus(
	ctx context.Context,
	dbJob *db.BatchItem,
	counts *openai.BatchRequestCounts,
	outputFileID string,
	errorFileID string,
	modifiers ...func(*openai.BatchStatusInfo),
) error {
	if dbJob == nil {
		return fmt.Errorf("dbJob is nil")
	}
	modifiers = append([]func(*openai.BatchStatusInfo){withFileIDs(outputFileID, errorFileID), withBatchErrors(nil)}, modifiers...)
	return s.updatePersistentStatus(ctx, dbJob, openai.BatchStatusFailed, counts, nil, dbJob.Status, modifiers...)
}

// UpdateCancelledStatus transitions the job to cancelled status and records partial file IDs.
// counts may be nil when the job was cancelled before execution (ingestion).
func (s *StatusUpdater) UpdateCancelledStatus(
	ctx context.Context,
	dbJob *db.BatchItem,
	counts *openai.BatchRequestCounts,
	outputFileID string,
	errorFileID string,
) error {
	return s.UpdatePersistentStatus(ctx, dbJob, openai.BatchStatusCancelled, counts, nil,
		withFileIDs(outputFileID, errorFileID),
	)
}

// UpdateExpiredStatus transitions the job to expired status and records partial file IDs.
// Per the OpenAI batch spec, completed requests are preserved in the output file and unexecuted
// requests are recorded in the error file with code "batch_expired". Both file IDs are optional.
func (s *StatusUpdater) UpdateExpiredStatus(
	ctx context.Context,
	dbJob *db.BatchItem,
	counts *openai.BatchRequestCounts,
	outputFileID string,
	errorFileID string,
) error {
	return s.UpdatePersistentStatus(ctx, dbJob, openai.BatchStatusExpired, counts, nil,
		withFileIDs(outputFileID, errorFileID),
	)
}
