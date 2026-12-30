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

package postgresql

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
)

// nonTerminalCondition is the SQL WHERE clause fragment that filters for
// non-terminal batch statuses. Computed once since terminal statuses are fixed.
var (
	nonTerminalCondition = buildNonTerminalCondition(colStatus)
	terminalCondition    = buildTerminalCondition(colStatus)
)

// buildNonTerminalCondition builds the fragment against the given status
// column reference, letting a caller qualify it (e.g. "b.status") when the
// query joins another table that also has a status column.
func buildNonTerminalCondition(column string) string {
	return column + `::jsonb->>'status' NOT IN (` + quotedTerminalStatuses() + `)`
}

func buildTerminalCondition(column string) string {
	return column + `::jsonb->>'status' IN (` + quotedTerminalStatuses() + `)`
}

func quotedTerminalStatuses() string {
	statuses := openai.TerminalStatuses()
	quoted := make([]string, len(statuses))
	for i, s := range statuses {
		quoted[i] = "'" + string(s) + "'"
	}
	return strings.Join(quoted, ",")
}

func isTerminalStatusJSON(status []byte) bool {
	if len(status) == 0 {
		return false
	}
	var info struct {
		Status openai.BatchStatus `json:"status"`
	}
	if err := json.Unmarshal(status, &info); err != nil {
		return false
	}
	return info.Status.IsTerminal()
}

const (
	colProcessorID             = "processor_id"
	colPriority                = "priority"
	colEpoch                   = "epoch"
	colRecoveryAttempts        = "recovery_attempts"
	colResumable               = "resumable"
	colOwnerLeaseExpiryAt      = "owner_lease_expires_at"
	colPublishedSeq            = "published_seq"
	colResultsRetentionSeconds = "results_retention_seconds"
	colResultsExpiresAt        = "results_expires_at"
	colResultsPurgedAt         = "results_purged_at"
)

var resultsExpiredCondition = colResultsExpiresAt + " IS NOT NULL AND " +
	colResultsPurgedAt + " IS NULL AND " +
	colResultsExpiresAt + " <= FLOOR(EXTRACT(EPOCH FROM NOW()))::BIGINT AND " +
	terminalCondition

const setResultsExpiresAtOnTerminal = colResultsExpiresAt +
	" = CASE WHEN " + colResultsRetentionSeconds + " IS NOT NULL AND " + colResultsRetentionSeconds +
	" > 0 AND " + colResultsExpiresAt + " IS NULL THEN FLOOR(EXTRACT(EPOCH FROM NOW()))::bigint + " +
	colResultsRetentionSeconds + " ELSE " + colResultsExpiresAt + " END"

func nullablePositiveInt64(v int64) any {
	if v > 0 {
		return v
	}
	return nil
}

// Compile-time checks.
var _ api.BatchProgressDBClient = (*PostgresBatchDBClient)(nil)

// Compile-time check: batchDescriptor implements TableDescriptor.
var _ TableDescriptor = (*batchDescriptor)(nil)

// batchDescriptor implements TableDescriptor for batch items.
type batchDescriptor struct{}

func (batchDescriptor) TableName() string { return "batch_items" }
func (batchDescriptor) ExtraColumns() []string {
	return []string{
		colProcessorID, colPriority, colEpoch, colRecoveryAttempts, colResumable, colOwnerLeaseExpiryAt,
		colPublishedSeq, colResultsRetentionSeconds, colResultsExpiresAt, colResultsPurgedAt,
	}
}

// PostgresBatchDBClient implements api.BatchDBClient using PostgreSQL.
type PostgresBatchDBClient struct {
	*pgCore
}

var _ api.BatchDBClient = (*PostgresBatchDBClient)(nil)

// NewPostgresBatchDBClient creates a new PostgreSQL batch database client.
func NewPostgresBatchDBClient(ctx context.Context, config *PostgreSQLConfig) (*PostgresBatchDBClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	pgCore, err := newPgCore(ctx, config, batchDescriptor{})
	if err != nil {
		return nil, err
	}

	logr.FromContextOrDiscard(ctx).Info("NewPostgresBatchDBClient: client created successfully")
	return &PostgresBatchDBClient{pgCore}, nil
}

func (c *PostgresBatchDBClient) Close() error {
	return c.close()
}

func (c *PostgresBatchDBClient) DBStore(ctx context.Context, item *api.BatchItem) (err error) {
	if item == nil {
		err = fmt.Errorf("item is nil")
		return
	}
	var processorID any = item.ProcessorID
	if item.ProcessorID == "" {
		processorID = nil
	}
	var ownerLeaseExpiresAt any
	if !item.OwnerLeaseExpiresAt.IsZero() {
		ownerLeaseExpiresAt = item.OwnerLeaseExpiresAt
	}
	if err = c.store(ctx, &item.BaseIndexes, &item.BaseContents, map[string]any{
		colProcessorID:             processorID,
		colPriority:                item.Priority,
		colEpoch:                   item.Epoch,
		colRecoveryAttempts:        item.RecoveryAttempts,
		colResumable:               item.Resumable,
		colOwnerLeaseExpiryAt:      ownerLeaseExpiresAt,
		colPublishedSeq:            item.PublishedSeq,
		colResultsRetentionSeconds: nullablePositiveInt64(item.ResultsRetentionSeconds),
		colResultsExpiresAt:        nullablePositiveInt64(item.ResultsExpiresAt),
		colResultsPurgedAt:         nullablePositiveInt64(item.ResultsPurgedAt),
	}); err != nil {
		return
	}
	return
}

func (c *PostgresBatchDBClient) DBGet(
	ctx context.Context, query *api.BatchQuery,
	includeStatic bool, start, limit int,
) (items []*api.BatchItem, cursor int, expectMore bool, err error) {
	if query == nil {
		return
	}

	var rawConditions []string
	if query.NonTerminal {
		rawConditions = append(rawConditions, nonTerminalCondition)
	}
	if query.HasProcessorID {
		rawConditions = append(rawConditions, colProcessorID+" IS NOT NULL")
	}
	if query.ResultsExpired {
		rawConditions = append(rawConditions, resultsExpiredCondition)
	}

	var extraFilters map[string]any
	if query.ProcessorID != "" {
		extraFilters = map[string]any{colProcessorID: query.ProcessorID}
	}

	indexes, contents, extras, cursor, expectMore, err := c.get(
		ctx, &query.BaseQuery, includeStatic, start, limit, extraFilters, rawConditions)
	if err != nil {
		return
	}

	items = make([]*api.BatchItem, len(indexes))
	for i := range indexes {
		processorID, _ := extras[i][colProcessorID].(string)
		priority, _ := extras[i][colPriority].(int64)
		epoch, _ := extras[i][colEpoch].(int64)
		recoveryAttempts, _ := extras[i][colRecoveryAttempts].(int64)
		resumable, _ := extras[i][colResumable].(bool)
		var ownerLeaseExpiresAt time.Time
		if v, ok := extras[i][colOwnerLeaseExpiryAt].(time.Time); ok {
			ownerLeaseExpiresAt = v
		}
		publishedSeq, _ := extras[i][colPublishedSeq].(int64)
		resultsRetention, _ := extras[i][colResultsRetentionSeconds].(int64)
		resultsExpiresAt, _ := extras[i][colResultsExpiresAt].(int64)
		resultsPurgedAt, _ := extras[i][colResultsPurgedAt].(int64)
		items[i] = &api.BatchItem{
			BaseIndexes:             *indexes[i],
			BaseContents:            *contents[i],
			ProcessorID:             processorID,
			Priority:                priority,
			Epoch:                   epoch,
			RecoveryAttempts:        recoveryAttempts,
			Resumable:               resumable,
			OwnerLeaseExpiresAt:     ownerLeaseExpiresAt,
			PublishedSeq:            publishedSeq,
			ResultsRetentionSeconds: resultsRetention,
			ResultsExpiresAt:        resultsExpiresAt,
			ResultsPurgedAt:         resultsPurgedAt,
		}
	}

	return
}

func (c *PostgresBatchDBClient) DBUpdate(ctx context.Context, item *api.BatchItem, expectedStatus []byte) (err error) {
	if item == nil {
		err = fmt.Errorf("item is nil")
		return
	}
	var updateConditions map[string]any
	if item.Epoch > 0 || item.BumpEpoch {
		updateConditions = map[string]any{colEpoch: item.Epoch}
	}
	var rawSets []string
	if item.BumpEpoch {
		rawSets = append(rawSets, colEpoch+" = "+colEpoch+" + 1")
	}
	if isTerminalStatusJSON(item.Status) {
		rawSets = append(rawSets, setResultsExpiresAtOnTerminal)
	}
	if item.ExpectedResumable != nil {
		if updateConditions == nil {
			updateConditions = make(map[string]any)
		}
		updateConditions[colResumable] = *item.ExpectedResumable
	}
	if err = c.update(ctx, &item.BaseIndexes, &item.BaseContents, expectedStatus, updateConditions, rawSets); err != nil {
		return
	}
	return
}

func (c *PostgresBatchDBClient) DBDelete(ctx context.Context, ids []string) (deletedIDs []string, err error) {
	if deletedIDs, err = c.delete(ctx, ids); err != nil {
		return
	}
	return
}

// DBUpdateProgress updates the in-flight request counts in the batch's status
// column, fenced by the batch's current epoch: a stale-epoch writer (a
// fenced-out processor incarnation) must not overwrite the current owner's
// counts, so a mismatched epoch matches no rows and is silently discarded.
func (c *PostgresBatchDBClient) DBUpdateProgress(ctx context.Context, id string, epoch int64, countsJSON []byte) error {
	if id == "" {
		return fmt.Errorf("DBUpdateProgress: empty ID")
	}

	sql := fmt.Sprintf(
		"UPDATE %s SET status = jsonb_set(COALESCE(status, '{}'::jsonb), '{request_counts}', $1::jsonb, true) "+
			"WHERE id = $2 AND "+nonTerminalCondition+" AND "+colEpoch+" = $3",
		c.desc.TableName(),
	)

	result, err := c.pool.Exec(ctx, sql, string(countsJSON), id, epoch)
	if err != nil {
		return fmt.Errorf("DBUpdateProgress: %w", err)
	}
	if result.RowsAffected() == 0 {
		// The epoch fence matched no row: this processor is no longer the owner
		// (its epoch was bumped by a reclaimer). Surface it so the caller can
		// abort instead of dispatching against a job it no longer owns.
		return fmt.Errorf("DBUpdateProgress: %w", api.ErrConflict)
	}
	return nil
}
