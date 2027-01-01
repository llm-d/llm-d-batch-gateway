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

// The file provides in-memory mock implementations for DBClient.
package mock

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"time"

	"github.com/llm-d/llm-d-batch-gateway/internal/database/api"
)

// MockDBClient is a generic in-memory implementation of api.DBClient[T, Q] for testing.
type MockDBClient[T any, Q any] struct {
	items           sync.Map
	idGetter        func(*T) string
	baseQueryGetter func(*Q) *api.BaseQuery

	// Now resolves the current time for expiry checks; defaults to time.Now.
	Now func() time.Time

	// QueryFilter is an optional callback for query-specific filtering beyond BaseQuery.
	// When set, it is called for each item during DBGet. Return true to include the item.
	QueryFilter func(item *T, query *Q) bool
}

func (m *MockDBClient[T, Q]) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

// NewMockDBClient creates a new mock DB client.
// idGetter extracts the ID from the item pointer.
// baseQueryGetter extracts the BaseQuery from the query pointer.
func NewMockDBClient[T any, Q any](idGetter func(*T) string, baseQueryGetter func(*Q) *api.BaseQuery) *MockDBClient[T, Q] {
	return &MockDBClient[T, Q]{
		idGetter:        idGetter,
		baseQueryGetter: baseQueryGetter,
	}
}

func (m *MockDBClient[T, Q]) DBStore(ctx context.Context, item *T) (err error) {
	if item == nil {
		return fmt.Errorf("item is nil")
	}
	id := m.idGetter(item)
	if id == "" {
		return fmt.Errorf("item has empty ID")
	}
	m.items.Store(id, item)
	return nil
}

func (m *MockDBClient[T, Q]) DBGet(
	ctx context.Context, query *Q,
	includeStatic bool, start, limit int) (
	items []*T, cursor int, expectMore bool, err error) {

	bq := m.baseQueryGetter(query)
	var allMatches []*T

	matchesAll := func(item *T) bool {
		if !m.matchesFilters(*item, bq) {
			return false
		}
		if batchQuery, ok := any(query).(*api.BatchQuery); ok && batchQuery.ResultsExpired {
			batchItem, ok := any(item).(*api.BatchItem)
			if !ok || batchItem.ResultsExpiresAt <= 0 || batchItem.ResultsPurgedAt > 0 ||
				batchItem.ResultsExpiresAt > m.now().Unix() || !batchStatusIsTerminal(batchItem.Status) {
				return false
			}
		}
		if m.QueryFilter != nil && !m.QueryFilter(item, query) {
			return false
		}
		return true
	}

	// If IDs are specified, get by IDs
	if len(bq.IDs) > 0 {
		for _, id := range bq.IDs {
			if value, ok := m.items.Load(id); ok {
				if item, ok := value.(*T); ok {
					if matchesAll(item) {
						allMatches = append(allMatches, item)
					}
				}
			}
		}
	} else {
		// Collect all items, applying filters
		m.items.Range(func(key, value any) bool {
			if item, ok := value.(*T); ok {
				if matchesAll(item) {
					allMatches = append(allMatches, item)
				}
			}
			return true
		})

		// Order by ID like the real database (sync.Map iteration order is random).
		sort.Slice(allMatches, func(i, j int) bool {
			if bq.Descending {
				return m.idGetter(allMatches[i]) > m.idGetter(allMatches[j])
			}
			return m.idGetter(allMatches[i]) < m.idGetter(allMatches[j])
		})

		// Keyset cursor: keep only items strictly after AfterID; it replaces the offset.
		if bq.AfterID != "" {
			start = 0
			kept := allMatches[:0]
			for _, item := range allMatches {
				id := m.idGetter(item)
				if (!bq.Descending && id > bq.AfterID) || (bq.Descending && id < bq.AfterID) {
					kept = append(kept, item)
				}
			}
			allMatches = kept
		}
	}

	// Handle pagination
	if start >= len(allMatches) {
		return
	}

	allMatches = allMatches[start:]

	if limit > 0 && len(allMatches) > limit {
		items = allMatches[:limit]
		expectMore = true
	} else {
		items = allMatches
	}

	cursor = start + len(items)

	return
}

func (m *MockDBClient[T, Q]) DBUpdate(ctx context.Context, item *T, expectedStatus []byte) (err error) {
	if item == nil {
		return fmt.Errorf("item is nil")
	}
	id := m.idGetter(item)
	if id == "" {
		return fmt.Errorf("item has empty ID")
	}
	existing, ok := m.items.Load(id)
	if !ok {
		return fmt.Errorf("cannot update item with ID '%s': item doesn't exist", id)
	}

	if existingItem, ok := existing.(*T); ok {
		val := reflect.ValueOf(*existingItem)

		// CAS: check expectedStatus matches current Status field.
		if expectedStatus != nil {
			statusField := val.FieldByName("Status")
			if statusField.IsValid() && statusField.Kind() == reflect.Slice {
				currentStatus, _ := statusField.Interface().([]byte)
				if !bytes.Equal(currentStatus, expectedStatus) {
					return fmt.Errorf("DBUpdate: %w", api.ErrConflict)
				}
			}
		}

		// Epoch fencing: if the update item has Epoch > 0, check it matches.
		updateVal := reflect.ValueOf(*item)
		epochField := updateVal.FieldByName("Epoch")
		bumpEpochField := updateVal.FieldByName("BumpEpoch")
		bumpEpoch := bumpEpochField.IsValid() && bumpEpochField.Kind() == reflect.Bool && bumpEpochField.Bool()
		if epochField.IsValid() && epochField.Kind() == reflect.Int64 && (epochField.Int() > 0 || bumpEpoch) {
			existingEpoch := val.FieldByName("Epoch")
			if existingEpoch.IsValid() && existingEpoch.Int() != epochField.Int() {
				return fmt.Errorf("DBUpdate: %w", api.ErrConflict)
			}
		}

		expectedResumableField := updateVal.FieldByName("ExpectedResumable")
		if expectedResumableField.IsValid() && expectedResumableField.Kind() == reflect.Pointer && !expectedResumableField.IsNil() {
			existingResumable := val.FieldByName("Resumable")
			if existingResumable.IsValid() && existingResumable.Kind() == reflect.Bool {
				if existingResumable.Bool() != expectedResumableField.Elem().Bool() {
					return fmt.Errorf("DBUpdate: %w", api.ErrConflict)
				}
				// Postgres uses resumable only as a WHERE condition — a status
				// write never changes the column. The item replacement below
				// must not drop it, or a later fenced write would conflict.
				reflect.ValueOf(item).Elem().FieldByName("Resumable").SetBool(existingResumable.Bool())
			}
		}

		// Mirror Postgres sparse UPDATE semantics for BatchItem and stamp
		// results_expires_at on terminal transition when retention is set.
		if existingBatch, ok := any(existingItem).(*api.BatchItem); ok {
			if updateBatch, ok := any(item).(*api.BatchItem); ok {
				copyItem := *updateBatch
				if copyItem.TenantID == "" {
					copyItem.TenantID = existingBatch.TenantID
				}
				if len(copyItem.Spec) == 0 {
					copyItem.Spec = existingBatch.Spec
				}
				if copyItem.PublishedSeq == 0 {
					copyItem.PublishedSeq = existingBatch.PublishedSeq
				}
				if copyItem.ResultsRetentionSeconds == 0 {
					copyItem.ResultsRetentionSeconds = existingBatch.ResultsRetentionSeconds
				}
				if existingBatch.ResultsExpiresAt > 0 {
					copyItem.ResultsExpiresAt = existingBatch.ResultsExpiresAt
				}
				if copyItem.ResultsPurgedAt == 0 {
					copyItem.ResultsPurgedAt = existingBatch.ResultsPurgedAt
				}
				if copyItem.ResultsRetentionSeconds > 0 && copyItem.ResultsExpiresAt == 0 && batchStatusIsTerminal(copyItem.Status) {
					copyItem.ResultsExpiresAt = m.now().Unix() + copyItem.ResultsRetentionSeconds
				}
				m.items.Store(id, any(&copyItem).(*T))
				return nil
			}
		}
	}

	m.items.Store(id, item)
	return nil
}

func batchStatusIsTerminal(status []byte) bool {
	if len(status) == 0 {
		return false
	}
	var st struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(status, &st); err != nil {
		return false
	}
	switch st.Status {
	case "completed", "failed", "expired", "cancelled":
		return true
	default:
		return false
	}
}

func (m *MockDBClient[T, Q]) DBDelete(ctx context.Context, ids []string) (deletedIDs []string, err error) {
	for _, id := range ids {
		if _, ok := m.items.LoadAndDelete(id); ok {
			deletedIDs = append(deletedIDs, id)
		}
	}
	return
}

func (m *MockDBClient[T, Q]) DBUpdateProgress(ctx context.Context, id string, epoch int64, countsJSON []byte) error {
	if id == "" {
		return fmt.Errorf("DBUpdateProgress: empty ID")
	}
	existing, ok := m.items.Load(id)
	if !ok {
		return fmt.Errorf("cannot update progress for ID '%s': item doesn't exist", id)
	}

	if existingItem, ok := existing.(*T); ok {
		// Copy-on-write: the map is thread-safe but the items are not, so the
		// merged status is published via Store on a shallow copy. SetBytes
		// swaps the slice header, leaving the previously stored item stable
		// for readers that loaded it concurrently.
		item := *existingItem
		val := reflect.ValueOf(&item).Elem()
		// Mirror the Postgres epoch fence: items with an Epoch field are only
		// updated when the caller carries the current epoch; a stale-epoch write
		// matches no rows, so surface ErrConflict to the caller.
		if epochField := val.FieldByName("Epoch"); epochField.IsValid() && epochField.Kind() == reflect.Int64 && epochField.Int() != epoch {
			return fmt.Errorf("DBUpdateProgress: %w", api.ErrConflict)
		}
		statusField := val.FieldByName("Status")
		if statusField.IsValid() && statusField.CanSet() && statusField.Kind() == reflect.Slice {
			currentStatus, _ := statusField.Interface().([]byte)
			var statusMap map[string]any
			if len(currentStatus) > 0 {
				_ = json.Unmarshal(currentStatus, &statusMap)
			}
			if statusMap == nil {
				statusMap = make(map[string]any)
			}
			if !json.Valid(countsJSON) {
				return fmt.Errorf("DBUpdateProgress: invalid request counts JSON")
			}
			statusMap["request_counts"] = json.RawMessage(countsJSON)
			newStatus, err := json.Marshal(statusMap)
			if err != nil {
				return fmt.Errorf("DBUpdateProgress: marshal status: %w", err)
			}
			statusField.SetBytes(newStatus)
		}
		m.items.Store(id, &item)
	}
	return nil
}

func (m *MockDBClient[T, Q]) GetContext(parentCtx context.Context, timeLimit time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parentCtx, timeLimit)
}

func (m *MockDBClient[T, Q]) Close() error {
	m.items.Clear()
	return nil
}

// matchesFilters checks if an item matches the query filters.
func (m *MockDBClient[T, Q]) matchesFilters(item T, query *api.BaseQuery) bool {
	val := reflect.ValueOf(item)

	// Filter by tenant if specified
	if query.TenantID != "" {
		tenantIDField := val.FieldByName("TenantID")
		if tenantIDField.IsValid() && tenantIDField.Kind() == reflect.String {
			if tenantIDField.String() != query.TenantID {
				return false
			}
		}
	}

	// Filter by expiry if specified
	if query.Expired {
		expiryField := val.FieldByName("Expiry")
		if expiryField.IsValid() && expiryField.Kind() == reflect.Int64 {
			expiry := expiryField.Int()
			if expiry == 0 || expiry > m.now().Unix() {
				return false
			}
		}
	}

	// Filter by tag selectors if specified
	if len(query.TagSelectors) > 0 {
		tagsField := val.FieldByName("Tags")
		if tagsField.IsValid() && tagsField.Kind() == reflect.Map {
			itemTags, ok := tagsField.Interface().(api.Tags)
			if !ok {
				return false
			}
			for tagKey, tagValue := range query.TagSelectors {
				if itemTagValue, ok := itemTags[tagKey]; !ok || itemTagValue != tagValue {
					return false
				}
			}
		} else {
			return false
		}
	}

	return true
}
