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

package batch

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"

	"github.com/go-logr/logr"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"

	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/common"
	"github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/logging"
)

const (
	defaultPartialResultsLimit = 20
	maxPartialResultsLimit     = 100
	partialResultsFetchConc    = 16
	batchReqIDPrefix           = "batch_req_"
	errCodeInvalidCursor       = "invalid_cursor"
	errCodeNotEnabled          = "partial_results_not_enabled"
	errCodeResultsExpired      = "results_expired"
)

// ListBatchResults returns a bounded page of committed request results ordered
// by monotonic per-batch publication sequence.
//
// Check order is strict:
//  1. Feature flag / store availability (404, also bypassed before auth via Route.SkipAuth)
//  2. AuthN + Tenant (middleware, 401) and non-empty batch_id (400)
//  3. Scoped batch + tenant lookup with DB-clock expiry inside REPEATABLE READ READ ONLY tx (uniform 404)
//  4. Opt-in check (409)
//  5. Expiry check BEFORE raw query parsing, cursor validation, or lookup (410)
//  6. Strict url.ParseQuery(r.URL.RawQuery) parameter validation (malformed/duplicate keys, limit 1..100) (400)
//  7. Strict public-ID cursor syntax validation (uniform 400 invalid_cursor)
//  8. Scoped keyset page query in the SAME REPEATABLE READ snapshot (400 invalid_cursor)
//  9. Overflow-safe byte check & pre-trim before bounded Retrieve + SHA-256 + ID check (410 on expiry race)
func (c *BatchAPIHandler) ListBatchResults(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	logger := logging.FromRequest(r)

	// 1. Feature flag and dependency gate.
	if !c.partialResultsAvailable() {
		common.WriteAPIError(w, r, openai.NewAPIError(http.StatusNotFound, "", "Not Found", nil))
		return
	}

	// 2. Path parameter and authenticated tenant.
	batchID := r.PathValue(common.PathParamBatchID)
	if batchID == "" {
		common.WriteAPIError(w, r, openai.NewAPIError(http.StatusBadRequest, "", common.PathParamBatchID+" is required", nil))
		return
	}
	tenantID := common.GetTenantIDFromContext(ctx)

	// 3–8. Single REPEATABLE READ READ ONLY snapshot for metadata, expiry,
	// cursor lookup, and keyset listing (released before any object-store I/O).
	var (
		status      openai.BatchStatusInfo
		earlyAPIErr *openai.APIError
		internalErr error
		internalMsg string
	)
	page, err := c.clients.Resumable.ReadBatchResultsPage(ctx, batchID, tenantID, func(meta *api.BatchResultsMeta) (api.BatchResultsPageQuery, error) {
		if meta.TenantID != tenantID {
			apiErr := openai.NewAPIError(http.StatusNotFound, "", fmt.Sprintf("Batch with ID %s not found", batchID), nil)
			earlyAPIErr = &apiErr
			return api.BatchResultsPageQuery{}, nil
		}

		var spec openai.BatchSpec
		if len(meta.Spec) > 0 {
			if err := json.Unmarshal(meta.Spec, &spec); err != nil {
				internalErr = err
				internalMsg = "failed to unmarshal batch spec"
				return api.BatchResultsPageQuery{}, nil
			}
		}
		if len(meta.Status) > 0 {
			if err := json.Unmarshal(meta.Status, &status); err != nil {
				internalErr = err
				internalMsg = "failed to unmarshal batch status"
				return api.BatchResultsPageQuery{}, nil
			}
		}

		// 4. Opt-in check.
		if !spec.PartialResults && meta.ResultsRetentionSeconds <= 0 {
			apiErr := openai.NewAPIErrorWithCode(
				http.StatusConflict, "invalid_request_error", errCodeNotEnabled,
				"Partial results are not enabled for this batch", nil,
			)
			earlyAPIErr = &apiErr
			return api.BatchResultsPageQuery{}, nil
		}

		// 5. Expiry check strictly BEFORE raw query parsing or cursor validation/lookup.
		if meta.ResultsExpired {
			apiErr := resultsExpiredAPIError()
			earlyAPIErr = &apiErr
			return api.BatchResultsPageQuery{}, nil
		}

		// 6–7. Strict raw query parsing and public-ID cursor validation.
		afterID, limit, apiErr := parseResultsQuery(r.URL.RawQuery)
		if apiErr != nil {
			earlyAPIErr = apiErr
			return api.BatchResultsPageQuery{}, nil
		}

		// 8. Scoped keyset page query in the same snapshot.
		return api.BatchResultsPageQuery{
			AfterRequestID: afterID,
			Limit:          limit,
			List:           true,
		}, nil
	})
	if err != nil {
		if errors.Is(err, api.ErrInvalidCursor) {
			writeInvalidCursorError(w, r)
			return
		}
		logger.Error(err, "failed to read batch results page")
		common.WriteInternalServerError(w, r)
		return
	}
	if internalErr != nil {
		logger.Error(internalErr, internalMsg)
		common.WriteInternalServerError(w, r)
		return
	}
	if earlyAPIErr != nil {
		common.WriteAPIError(w, r, *earlyAPIErr)
		return
	}
	if page == nil || page.Meta == nil {
		common.WriteAPIError(w, r, openai.NewAPIError(http.StatusNotFound, "", fmt.Sprintf("Batch with ID %s not found", batchID), nil))
		return
	}
	meta := page.Meta
	entries := page.Entries
	hasMore := page.HasMore

	// 9. Validate ResultBytes and pre-trim by byte cap BEFORE calling storage.Retrieve.
	maxBytes := c.config.BatchAPI.GetPartialResultsMaxBytes()
	entries, trimmed, err := trimEntriesByByteCap(entries, maxBytes)
	if err != nil {
		logger.Error(err, "invalid batch result entry metadata")
		common.WriteInternalServerError(w, r)
		return
	}
	if trimmed {
		hasMore = true
	}

	records := make([]openai.BatchResultRecord, len(entries))
	if len(entries) > 0 {
		folder, err := ucom.GetFolderNameByTenantID(meta.TenantID)
		if err != nil {
			logger.Error(err, "failed to resolve tenant folder for partial results")
			common.WriteInternalServerError(w, r)
			return
		}
		g, gctx := errgroup.WithContext(ctx)
		g.SetLimit(partialResultsFetchConc)
		for i, entry := range entries {
			g.Go(func() error {
				rec, err := c.fetchAndVerifyResultRecord(gctx, folder, entry)
				if err != nil {
					return err
				}
				records[i] = rec
				return nil
			})
		}
		if err := g.Wait(); err != nil {
			if errors.Is(err, os.ErrNotExist) {
				fresh, ferr := c.clients.Resumable.GetBatchResultsMeta(ctx, batchID, tenantID)
				if ferr != nil {
					logger.Error(ferr, "failed to re-check batch expiry after missing result object")
					common.WriteInternalServerError(w, r)
					return
				}
				if fresh != nil && fresh.ResultsExpired {
					writeResultsExpiredError(w, r)
					return
				}
			}
			logger.Error(err, "failed to fetch committed batch result object")
			common.WriteInternalServerError(w, r)
			return
		}
	}

	var resultsExpiresAt *int64
	if meta.ResultsExpiresAt > 0 {
		exp := meta.ResultsExpiresAt
		resultsExpiresAt = &exp
	}
	resp := openai.ListBatchResultsResponse{
		Object:           "list",
		BatchID:          batchID,
		BatchStatus:      status.Status,
		RequestCounts:    status.RequestCounts,
		ResultsExpiresAt: resultsExpiresAt,
		Data:             records,
		HasMore:          hasMore,
	}
	if len(records) > 0 {
		first := records[0].ID
		last := records[len(records)-1].ID
		resp.FirstID = &first
		resp.LastID = &last
	}

	logger.V(logging.DEBUG).Info("list batch results succeeded", "count", len(records), "hasMore", hasMore)
	common.WriteJSONResponse(w, r, http.StatusOK, resp)
}

func (c *BatchAPIHandler) fetchAndVerifyResultRecord(ctx context.Context, folder string, entry *api.ResumableEntry) (openai.BatchResultRecord, error) {
	if entry.ResultKey == "" {
		return openai.BatchResultRecord{}, fmt.Errorf("missing result key for entry %s", entry.RequestID)
	}
	if entry.ResultBytes <= 0 || entry.ResultBytes == math.MaxInt64 {
		return openai.BatchResultRecord{}, fmt.Errorf("invalid result size %d for entry %s", entry.ResultBytes, entry.RequestID)
	}
	// Quiet per-object file-store INFO logs on the polling hot path while keeping OTel spans in ctx.
	retrieveCtx := logr.NewContext(ctx, logr.Discard())
	reader, _, err := c.clients.File.Retrieve(retrieveCtx, entry.ResultKey, folder)
	if err != nil {
		return openai.BatchResultRecord{}, err
	}
	defer reader.Close()

	buf, err := io.ReadAll(io.LimitReader(reader, entry.ResultBytes+1))
	if err != nil {
		return openai.BatchResultRecord{}, fmt.Errorf("read result %s: %w", entry.RequestID, err)
	}
	if int64(len(buf)) != entry.ResultBytes {
		return openai.BatchResultRecord{}, fmt.Errorf("result %s size mismatch: got %d want %d", entry.RequestID, len(buf), entry.ResultBytes)
	}
	sum := sha256.Sum256(buf)
	if hex.EncodeToString(sum[:]) != entry.ResultSHA256 {
		return openai.BatchResultRecord{}, fmt.Errorf("result %s digest mismatch", entry.RequestID)
	}

	var rec openai.BatchResultRecord
	dec := json.NewDecoder(bytes.NewReader(bytes.TrimSpace(buf)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&rec); err != nil {
		return openai.BatchResultRecord{}, fmt.Errorf("decode result %s: %w", entry.RequestID, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return openai.BatchResultRecord{}, fmt.Errorf("trailing data in result %s", entry.RequestID)
	}
	if rec.ID != entry.RequestID || rec.CustomID != entry.CustomID {
		return openai.BatchResultRecord{}, fmt.Errorf("result identity mismatch for %s", entry.RequestID)
	}
	return rec, nil
}

func trimEntriesByByteCap(entries []*api.ResumableEntry, maxBytes int64) ([]*api.ResumableEntry, bool, error) {
	for _, e := range entries {
		if e.ResultBytes <= 0 || e.ResultBytes == math.MaxInt64 {
			return nil, false, fmt.Errorf("invalid result size %d for entry %s", e.ResultBytes, e.RequestID)
		}
	}
	if len(entries) <= 1 || maxBytes <= 0 {
		return entries, false, nil
	}
	var total int64
	for i, e := range entries {
		if i > 0 && (total >= maxBytes || e.ResultBytes > maxBytes-total) {
			return entries[:i], true, nil
		}
		if e.ResultBytes > math.MaxInt64-total {
			total = math.MaxInt64
		} else {
			total += e.ResultBytes
		}
	}
	return entries, false, nil
}

func parseResultsQuery(rawQuery string) (string, int, *openai.APIError) {
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		if rawQueryTargetsAfterError(rawQuery) {
			apiErr := invalidCursorAPIError()
			return "", 0, &apiErr
		}
		apiErr := openai.NewAPIError(http.StatusBadRequest, "invalid_request_error", "invalid query parameter encoding", nil)
		return "", 0, &apiErr
	}

	limit, errMsg := parseStrictLimit(q)
	if errMsg != "" {
		param := common.QueryParamLimit
		apiErr := openai.NewAPIError(http.StatusBadRequest, "invalid_request_error", errMsg, &param)
		return "", 0, &apiErr
	}
	afterValues, hasAfter := q[common.QueryParamAfter]
	if len(afterValues) > 1 {
		apiErr := invalidCursorAPIError()
		return "", 0, &apiErr
	}

	var afterID string
	if hasAfter {
		if !isCanonicalBatchReqID(afterValues[0]) {
			apiErr := invalidCursorAPIError()
			return "", 0, &apiErr
		}
		afterID = afterValues[0]
	}
	return afterID, limit, nil
}

func rawQueryTargetsAfterError(rawQuery string) bool {
	for _, seg := range strings.Split(rawQuery, "&") {
		if seg == "" {
			continue
		}
		if _, err := url.ParseQuery(seg); err == nil {
			continue
		}
		key := seg
		if k, _, found := strings.Cut(seg, "="); found {
			key = k
		}
		if k, _, found := strings.Cut(key, ";"); found {
			key = k
		}
		if unescaped, err := url.QueryUnescape(key); err == nil {
			key = unescaped
		}
		if key == common.QueryParamAfter {
			return true
		}
	}
	return false
}

func parseStrictLimit(q url.Values) (int, string) {
	vals, ok := q[common.QueryParamLimit]
	if !ok {
		return defaultPartialResultsLimit, ""
	}
	if len(vals) != 1 || !isASCIIDigits(vals[0]) {
		return 0, "invalid limit parameter: must be an integer between 1 and 100"
	}
	parsed, err := strconv.Atoi(vals[0])
	if err != nil || parsed < 1 || parsed > maxPartialResultsLimit {
		return 0, "invalid limit parameter: must be between 1 and 100"
	}
	return parsed, ""
}

func isASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func isCanonicalBatchReqID(after string) bool {
	suffix, ok := strings.CutPrefix(after, batchReqIDPrefix)
	if !ok {
		return false
	}
	u, err := uuid.Parse(suffix)
	return err == nil && u.String() == suffix
}

func invalidCursorAPIError() openai.APIError {
	param := common.QueryParamAfter
	return openai.NewAPIErrorWithCode(
		http.StatusBadRequest, "invalid_request_error", errCodeInvalidCursor,
		"Invalid after cursor for this batch", &param,
	)
}

func resultsExpiredAPIError() openai.APIError {
	return openai.NewAPIErrorWithCode(
		http.StatusGone, "invalid_request_error", errCodeResultsExpired,
		"Partial results for this batch have expired", nil,
	)
}

func writeInvalidCursorError(w http.ResponseWriter, r *http.Request) {
	common.WriteAPIError(w, r, invalidCursorAPIError())
}

func writeResultsExpiredError(w http.ResponseWriter, r *http.Request) {
	common.WriteAPIError(w, r, resultsExpiredAPIError())
}
