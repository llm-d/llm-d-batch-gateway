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
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"

	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/common"
	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/middleware"
	dbapi "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	mockapi "github.com/llm-d/llm-d-batch-gateway/internal/database/mock"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/converter"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
)

type failingBatchDB struct {
	*mockapi.MockDBClient[dbapi.BatchItem, dbapi.BatchQuery]
	err error
}

func (f *failingBatchDB) DBGet(context.Context, *dbapi.BatchQuery, bool, int, int) ([]*dbapi.BatchItem, int, bool, error) {
	return nil, 0, false, f.err
}

const browserAcceptHeader = "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"

var cspStyleNonceRe = regexp.MustCompile(`style-src 'nonce-([^']+)'`)

func storeBatchForTenant(t *testing.T, handler *BatchAPIHandler, tenantID string, b *openai.Batch) {
	t.Helper()
	item, err := converter.BatchToDBItem(b, tenantID, map[string]string{})
	if err != nil {
		t.Fatalf("BatchToDBItem(%s): %v", b.ID, err)
	}
	if err := handler.clients.BatchDB.DBStore(context.Background(), item); err != nil {
		t.Fatalf("DBStore(%s): %v", b.ID, err)
	}
}

func extractCSPNonce(t *testing.T, csp string) string {
	t.Helper()
	m := cspStyleNonceRe.FindStringSubmatch(csp)
	if len(m) != 2 || m[1] == "" {
		t.Fatalf("missing style-src nonce in CSP: %q", csp)
	}
	return m[1]
}

func assertCommonHTMLSecurity(t *testing.T, rr *httptest.ResponseRecorder, allowScript bool) string {
	t.Helper()
	hdr := rr.Header()
	if got := hdr.Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("Content-Type = %q, want text/html; charset=utf-8", got)
	}
	if got := hdr.Get("Cache-Control"); got != "no-store" {
		t.Errorf("Cache-Control = %q, want no-store", got)
	}
	if got := hdr.Get("Referrer-Policy"); got != "no-referrer" {
		t.Errorf("Referrer-Policy = %q, want no-referrer", got)
	}
	if got := hdr.Values("Vary"); len(got) != 1 || got[0] != "Accept" {
		t.Errorf("Vary = %v, want [Accept]", got)
	}
	if got := hdr.Values("X-Content-Type-Options"); len(got) != 1 || got[0] != "nosniff" {
		t.Errorf("X-Content-Type-Options = %v, want [nosniff]", got)
	}
	if got := hdr.Values("X-Frame-Options"); len(got) != 1 || got[0] != "DENY" {
		t.Errorf("X-Frame-Options = %v, want [DENY]", got)
	}

	csp := hdr.Get("Content-Security-Policy")
	nonce := extractCSPNonce(t, csp)
	for _, forbidden := range []string{"unsafe-inline", "unsafe-eval"} {
		if strings.Contains(csp, forbidden) {
			t.Errorf("CSP must not contain %q: %q", forbidden, csp)
		}
	}
	if allowScript {
		wantScript := "script-src 'nonce-" + nonce + "'"
		if !strings.Contains(csp, wantScript) || !strings.Contains(csp, "connect-src 'self'") {
			t.Errorf("polling CSP missing %q or connect-src 'self': %q", wantScript, csp)
		}
	} else {
		if !strings.Contains(csp, "script-src 'none'") || !strings.Contains(csp, "connect-src 'none'") {
			t.Errorf("static CSP must disable script/connect: %q", csp)
		}
	}
	return nonce
}

func assertReadOnlyNoInline(t *testing.T, body string) {
	t.Helper()
	lower := strings.ToLower(body)
	for _, forbidden := range []string{"<form", "style=\"", "onclick=", "innerhtml", "/cancel"} {
		if strings.Contains(lower, forbidden) {
			t.Errorf("HTML body contains forbidden token %q", forbidden)
		}
	}
}

func TestBatchHTMLRenderer_TemplatesParse(t *testing.T) {
	t.Run("embedded templates parse cleanly", func(t *testing.T) {
		r := newBatchHTMLRenderer()
		if r.parseErr != nil {
			t.Fatalf("newBatchHTMLRenderer() parseErr = %v, want nil", r.parseErr)
		}
	})

	t.Run("parse error fails closed with 500", func(t *testing.T) {
		r := &batchHTMLRenderer{parseErr: errors.New("broken template")}
		req := httptest.NewRequest(http.MethodGet, "/v1/batches", nil)
		rr := httptest.NewRecorder()
		r.renderList(rr, req, openai.ListBatchResponse{}, batchListViewParams{Limit: 20})
		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("status = %d, want 500", rr.Code)
		}
		if got := rr.Header().Get("Cache-Control"); got != "no-store" {
			t.Errorf("Cache-Control = %q, want no-store", got)
		}
		if got := rr.Header().Get("Vary"); got != "Accept" {
			t.Errorf("Vary = %q, want Accept", got)
		}
		if got := rr.Header().Get("Content-Type"); got != "text/plain; charset=utf-8" {
			t.Errorf("Content-Type = %q, want text/plain; charset=utf-8", got)
		}
	})

	t.Run("nil receiver fails closed with 500 without panic", func(t *testing.T) {
		var r *batchHTMLRenderer
		calls := []struct {
			name string
			fn   func(http.ResponseWriter, *http.Request)
		}{
			{name: "renderList", fn: func(w http.ResponseWriter, req *http.Request) {
				r.renderList(w, req, openai.ListBatchResponse{}, batchListViewParams{Limit: 20})
			}},
			{name: "renderDetail", fn: func(w http.ResponseWriter, req *http.Request) {
				r.renderDetail(w, req, &openai.Batch{ID: "batch_nil"})
			}},
			{name: "renderError", fn: func(w http.ResponseWriter, req *http.Request) {
				r.renderError(w, req, openai.NewAPIError(http.StatusBadRequest, "", "bad", nil))
			}},
		}
		for _, tc := range calls {
			t.Run(tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/v1/batches", nil)
				rr := httptest.NewRecorder()
				tc.fn(rr, req)
				if rr.Code != http.StatusInternalServerError {
					t.Errorf("status = %d, want 500", rr.Code)
				}
				if got := rr.Header().Get("Cache-Control"); got != "no-store" {
					t.Errorf("Cache-Control = %q, want no-store", got)
				}
			})
		}
	})
}

func TestBatchHandler_JSONByteParity(t *testing.T) {
	handler := setupTestHandler()
	if err := handler.clients.FileDB.DBStore(context.Background(), &dbapi.FileItem{
		BaseIndexes: dbapi.BaseIndexes{ID: "file_in_parity", TenantID: common.DefaultTenantID},
		Purpose:     string(openai.FileObjectPurposeBatch),
	}); err != nil {
		t.Fatalf("store input file: %v", err)
	}
	b := &openai.Batch{
		ID: "batch_parity_1",
		BatchSpec: openai.BatchSpec{
			Object:           "batch",
			Endpoint:         openai.EndpointChatCompletions,
			InputFileID:      "file_in_parity",
			CompletionWindow: "24h",
			CreatedAt:        1700000000,
		},
		BatchStatusInfo: openai.BatchStatusInfo{
			Status:        openai.BatchStatusInProgress,
			RequestCounts: openai.BatchRequestCounts{Total: 10, Completed: 3, Failed: 1},
		},
	}
	storeBatchForTenant(t, handler, common.DefaultTenantID, b)

	acceptCases := []struct {
		name   string
		accept string
	}{
		{name: "missing"},
		{name: "wildcard", accept: "*/*"},
		{name: "json", accept: "application/json"},
		{name: "html q=0", accept: "text/html;q=0"},
		{name: "equal q tie", accept: "text/html, application/json"},
	}

	endpoints := []struct {
		name   string
		target string
		call   func(w http.ResponseWriter, r *http.Request)
	}{
		{name: "ListBatches", target: "/v1/batches?limit=10", call: handler.ListBatches},
		{name: "RetrieveBatch", target: "/v1/batches/batch_parity_1", call: handler.RetrieveBatch},
		{name: "ListBatchesError", target: "/v1/batches?limit=0", call: handler.ListBatches},
		{name: "RetrieveBatchNotFound", target: "/v1/batches/batch_missing", call: handler.RetrieveBatch},
	}

	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			var baselineStatus int
			var baselineBody []byte
			for i, ac := range acceptCases {
				t.Run(ac.name, func(t *testing.T) {
					req := httptest.NewRequest(http.MethodGet, ep.target, nil)
					if strings.HasPrefix(ep.target, "/v1/batches/") {
						req.SetPathValue(common.PathParamBatchID, strings.TrimPrefix(ep.target, "/v1/batches/"))
					}
					if ac.accept != "" {
						req.Header.Set("Accept", ac.accept)
					}
					rr := httptest.NewRecorder()
					ep.call(rr, req)

					if i == 0 {
						baselineStatus = rr.Code
						baselineBody = bytes.Clone(rr.Body.Bytes())
					} else {
						if rr.Code != baselineStatus {
							t.Fatalf("status = %d, want %d", rr.Code, baselineStatus)
						}
						if !bytes.Equal(rr.Body.Bytes(), baselineBody) {
							t.Fatalf("body mismatch:\ngot:  %s\nwant: %s", rr.Body.String(), string(baselineBody))
						}
					}
					if got := rr.Header().Get("Content-Type"); got != "application/json" {
						t.Errorf("Content-Type = %q, want application/json", got)
					}
					if got := rr.Header().Get("Vary"); got != "Accept" {
						t.Errorf("Vary = %q, want Accept", got)
					}
					if got := rr.Header().Get("Cache-Control"); got != "" {
						t.Errorf("JSON response unexpectedly set Cache-Control=%q", got)
					}
					if got := rr.Header().Get("Content-Security-Policy"); got != "" {
						t.Errorf("JSON response unexpectedly set CSP=%q", got)
					}
				})
			}
		})
	}

	t.Run("mutating endpoints ignore Accept text/html", func(t *testing.T) {
		createReq := httptest.NewRequest(http.MethodPost, "/v1/batches", strings.NewReader(
			`{"input_file_id":"file_in_parity","endpoint":"/v1/chat/completions","completion_window":"24h"}`,
		))
		createReq.Header.Set("Accept", browserAcceptHeader)
		createRR := httptest.NewRecorder()
		handler.CreateBatch(createRR, createReq)
		if got := createRR.Header().Get("Content-Type"); got != "application/json" {
			t.Errorf("CreateBatch Content-Type = %q, want application/json", got)
		}

		cancelReq := httptest.NewRequest(http.MethodPost, "/v1/batches/batch_parity_1/cancel", nil)
		cancelReq.SetPathValue(common.PathParamBatchID, "batch_parity_1")
		cancelReq.Header.Set("Accept", browserAcceptHeader)
		cancelRR := httptest.NewRecorder()
		handler.CancelBatch(cancelRR, cancelReq)
		if got := cancelRR.Header().Get("Content-Type"); got != "application/json" {
			t.Errorf("CancelBatch Content-Type = %q, want application/json", got)
		}
	})
}

func TestBatchHandler_HTMLListView(t *testing.T) {
	t.Run("empty state", func(t *testing.T) {
		handler := setupTestHandler()
		req := httptest.NewRequest(http.MethodGet, "/v1/batches", nil)
		req.Header.Set("Accept", browserAcceptHeader)
		rr := httptest.NewRecorder()
		handler.ListBatches(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		assertCommonHTMLSecurity(t, rr, false)
		body := rr.Body.String()
		assertReadOnlyNoInline(t, body)
		if !strings.Contains(body, "No batches found for this page.") {
			t.Errorf("expected empty state copy in list view")
		}
	})

	t.Run("paginated list preserves limit and after without unsupported order", func(t *testing.T) {
		handler := setupTestHandler()
		outID := "file_out_1"
		errID := "file_err_1"
		for _, b := range []*openai.Batch{
			{
				ID: "batch_list_1",
				BatchSpec: openai.BatchSpec{
					Object:           "batch",
					Endpoint:         openai.EndpointChatCompletions,
					InputFileID:      "file_in_1",
					CompletionWindow: "24h",
					CreatedAt:        1700000001,
				},
				BatchStatusInfo: openai.BatchStatusInfo{
					Status:        openai.BatchStatusCompleted,
					Model:         "qwen-3",
					OutputFileID:  &outID,
					ErrorFileID:   &errID,
					RequestCounts: openai.BatchRequestCounts{Total: 10, Completed: 8, Failed: 2},
				},
			},
			{
				ID: "batch_list_2",
				BatchSpec: openai.BatchSpec{
					Object:           "batch",
					Endpoint:         openai.EndpointEmbeddings,
					InputFileID:      "file_in_2",
					CompletionWindow: "24h",
					CreatedAt:        1700000002,
				},
				BatchStatusInfo: openai.BatchStatusInfo{
					Status:        openai.BatchStatusInProgress,
					RequestCounts: openai.BatchRequestCounts{Total: 5, Completed: 1, Failed: 0},
				},
			},
		} {
			storeBatchForTenant(t, handler, common.DefaultTenantID, b)
		}

		req := httptest.NewRequest(http.MethodGet, "/v1/batches?order=desc&after=1&limit=5", nil)
		req.Header.Set("Accept", browserAcceptHeader)
		rr := httptest.NewRecorder()
		handler.ListBatches(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		assertCommonHTMLSecurity(t, rr, false)
		descBody := rr.Body.String()
		assertReadOnlyNoInline(t, descBody)
		if strings.Contains(descBody, "order=desc") || strings.Contains(descBody, "desc") {
			t.Errorf("list HTML must omit unsupported order=desc from summary and links")
		}
		for _, want := range []string{"limit=5", "after=1", "First page"} {
			if !strings.Contains(descBody, want) {
				t.Errorf("list HTML missing %q", want)
			}
		}

		// JSON contract with ?order=desc remains unchanged.
		jsonReq := httptest.NewRequest(http.MethodGet, "/v1/batches?order=desc&after=1&limit=5", nil)
		jsonRR := httptest.NewRecorder()
		handler.ListBatches(jsonRR, jsonReq)
		if jsonRR.Code != http.StatusOK || jsonRR.Header().Get("Content-Type") != "application/json" {
			t.Errorf("JSON ?order=desc failed: code=%d ct=%q", jsonRR.Code, jsonRR.Header().Get("Content-Type"))
		}

		req = httptest.NewRequest(http.MethodGet, "/v1/batches?limit=1&after=0&order=desc", nil)
		req.Header.Set("Accept", browserAcceptHeader)
		rr = httptest.NewRecorder()
		handler.ListBatches(rr, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rr.Code)
		}
		assertCommonHTMLSecurity(t, rr, false)
		body := rr.Body.String()
		assertReadOnlyNoInline(t, body)
		for _, want := range []string{
			`href="/v1/batches/batch_list_1"`,
			`href="/v1/files/file_out_1/content"`,
			`href="/v1/files/file_err_1/content"`,
			"badge-completed",
			"qwen-3",
			"<progress",
			"limit=1",
			"after=batch_list_1",
			"First page",
			"Next page",
		} {
			if !strings.Contains(body, want) {
				t.Errorf("list HTML missing %q", want)
			}
		}
		if strings.Contains(body, "order=") {
			t.Errorf("list HTML pager links must not include unsupported order param")
		}

		headReq := httptest.NewRequest(http.MethodHead, "/v1/batches?limit=1&after=0&order=desc", nil)
		headReq.Header.Set("Accept", browserAcceptHeader)
		headRR := httptest.NewRecorder()
		handler.ListBatches(headRR, headReq)
		if headRR.Code != http.StatusOK {
			t.Fatalf("HEAD status = %d, want 200", headRR.Code)
		}
		assertCommonHTMLSecurity(t, headRR, false)
		if headRR.Body.Len() != 0 {
			t.Errorf("HEAD body length = %d, want 0", headRR.Body.Len())
		}
		if headRR.Header().Get("Content-Length") == "" {
			t.Errorf("HEAD missing Content-Length header")
		}
	})
}

func TestBatchHandler_HTMLDetailView(t *testing.T) {
	outID := "file_out_det"
	errID := "file_err_det"
	inProg := int64(1700000010)
	completed := int64(1700000020)
	param := "messages"
	line := int64(7)

	cases := []struct {
		name        string
		batch       *openai.Batch
		allowScript bool
		wantContain []string
		wantAbsent  []string
	}{
		{
			name: "running without results emits nonced poll script",
			batch: &openai.Batch{
				ID: "batch_running",
				BatchSpec: openai.BatchSpec{
					Object:           "batch",
					Endpoint:         openai.EndpointChatCompletions,
					InputFileID:      "file_in_r",
					CompletionWindow: "24h",
					CreatedAt:        1700000000,
				},
				BatchStatusInfo: openai.BatchStatusInfo{
					Status:        openai.BatchStatusValidating,
					RequestCounts: openai.BatchRequestCounts{Total: 0, Completed: 0, Failed: 0},
				},
			},
			allowScript: true,
			wantContain: []string{
				"No result files available yet (job is still running).",
				"Validating input",
				"<noscript>",
				"credentials: 'same-origin'",
				`headers: { "Accept": "application/json" }`,
				"Service unavailable",
				"Failed refresh",
				"visibilitychange",
				"encodeURIComponent",
			},
			wantAbsent: []string{"/v1/files/file_out_det/content"},
		},
		{
			name: "completed terminal with downloads job errors usage and sorted metadata",
			batch: &openai.Batch{
				ID: "batch_completed",
				BatchSpec: openai.BatchSpec{
					Object:           "batch",
					Endpoint:         openai.EndpointChatCompletions,
					InputFileID:      "file_in_c",
					CompletionWindow: "24h",
					CreatedAt:        1700000000,
					Metadata:         map[string]string{"zeta": "2", "alpha": "1"},
				},
				BatchStatusInfo: openai.BatchStatusInfo{
					Status:        openai.BatchStatusCompleted,
					InProgressAt:  &inProg,
					CompletedAt:   &completed,
					Model:         "model-x",
					OutputFileID:  &outID,
					ErrorFileID:   &errID,
					RequestCounts: openai.BatchRequestCounts{Total: 5, Completed: 4, Failed: 3},
					Errors: &openai.BatchErrors{
						Object: "list",
						Data: []openai.BatchError{
							{Code: "invalid_request", Message: "bad line", Param: &param, Line: &line},
						},
					},
					Usage: &openai.BatchUsage{
						InputTokens:         100,
						InputTokensDetails:  openai.BatchUsageInputTokensDetails{CachedTokens: 20},
						OutputTokens:        50,
						OutputTokensDetails: openai.BatchUsageOutputTokensDetails{ReasoningTokens: 10},
						TotalTokens:         150,
					},
				},
			},
			allowScript: false,
			wantContain: []string{
				"Terminal status (completed)",
				`/v1/files/file_out_det/content`,
				`/v1/files/file_err_det/content`,
				"not a complete list of per-request failures",
				"invalid_request",
				"bad line",
				"messages",
				"line 7",
				"2023-11-14T22:13:40Z",
				"Total tokens",
				"150",
				`<div id="count-remaining" class="metric-val">0</div>`,
			},
			wantAbsent: []string{"<script"},
		},
		{
			name: "failed terminal disables script",
			batch: &openai.Batch{
				ID: "batch_failed",
				BatchSpec: openai.BatchSpec{
					Object:           "batch",
					Endpoint:         openai.EndpointChatCompletions,
					InputFileID:      "file_in_f",
					CompletionWindow: "24h",
					CreatedAt:        1700000000,
				},
				BatchStatusInfo: openai.BatchStatusInfo{Status: openai.BatchStatusFailed},
			},
			wantContain: []string{"Terminal status (failed)", "No output or error files were generated for this batch."},
			wantAbsent:  []string{"<script"},
		},
		{
			name: "expired terminal disables script",
			batch: &openai.Batch{
				ID: "batch_expired",
				BatchSpec: openai.BatchSpec{
					Object:           "batch",
					Endpoint:         openai.EndpointChatCompletions,
					InputFileID:      "file_in_e",
					CompletionWindow: "24h",
					CreatedAt:        1700000000,
				},
				BatchStatusInfo: openai.BatchStatusInfo{Status: openai.BatchStatusExpired},
			},
			wantContain: []string{"Terminal status (expired)"},
			wantAbsent:  []string{"<script"},
		},
		{
			name: "cancelled terminal disables script",
			batch: &openai.Batch{
				ID: "batch_cancelled",
				BatchSpec: openai.BatchSpec{
					Object:           "batch",
					Endpoint:         openai.EndpointChatCompletions,
					InputFileID:      "file_in_x",
					CompletionWindow: "24h",
					CreatedAt:        1700000000,
				},
				BatchStatusInfo: openai.BatchStatusInfo{Status: openai.BatchStatusCancelled},
			},
			wantContain: []string{"Terminal status (cancelled)"},
			wantAbsent:  []string{"<script"},
		},
	}

	var prevNonce string
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			handler := setupTestHandler()
			storeBatchForTenant(t, handler, common.DefaultTenantID, tc.batch)

			req := httptest.NewRequest(http.MethodGet, "/v1/batches/"+tc.batch.ID, nil)
			req.SetPathValue(common.PathParamBatchID, tc.batch.ID)
			req.Header.Set("Accept", browserAcceptHeader)
			rr := httptest.NewRecorder()
			handler.RetrieveBatch(rr, req)

			if rr.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", rr.Code)
			}
			nonce := assertCommonHTMLSecurity(t, rr, tc.allowScript)
			if nonce == prevNonce {
				t.Errorf("reused CSP nonce across requests: %q", nonce)
			}
			prevNonce = nonce

			body := rr.Body.String()
			assertReadOnlyNoInline(t, body)
			if tc.allowScript {
				if !strings.Contains(body, `<button id="retry-btn" class="btn hidden" type="button">Retry now</button>`) {
					t.Errorf("running detail HTML missing hidden Retry button")
				}
			} else if strings.Contains(body, `id="retry-btn"`) {
				t.Errorf("terminal detail HTML must omit Retry button")
			}
			btnIdx := strings.Index(body, ".btn {")
			hiddenIdx := strings.Index(body, "[hidden], .hidden, .btn.hidden { display: none; }")
			if btnIdx < 0 || hiddenIdx <= btnIdx {
				t.Errorf("CSS must define [hidden], .hidden, .btn.hidden after .btn { (btnIdx=%d, hiddenIdx=%d)", btnIdx, hiddenIdx)
			}
			if !strings.Contains(body, ".card dl + h2 { margin-top: 16px; }") {
				t.Errorf("CSS missing .card dl + h2 spacing rule")
			}
			for _, want := range tc.wantContain {
				// Accept JS single quotes or double quotes in poll snippet.
				if !strings.Contains(body, want) && !strings.Contains(body, strings.ReplaceAll(want, "'", `"`)) {
					t.Errorf("detail HTML missing %q", want)
				}
			}
			for _, absent := range tc.wantAbsent {
				if strings.Contains(body, absent) {
					t.Errorf("detail HTML unexpectedly contains %q", absent)
				}
			}
			if tc.batch.ID == "batch_completed" {
				if strings.Index(body, ">alpha<") > strings.Index(body, ">zeta<") {
					t.Errorf("metadata keys not sorted: alpha must appear before zeta")
				}
			}

			headReq := httptest.NewRequest(http.MethodHead, "/v1/batches/"+tc.batch.ID, nil)
			headReq.SetPathValue(common.PathParamBatchID, tc.batch.ID)
			headReq.Header.Set("Accept", browserAcceptHeader)
			headRR := httptest.NewRecorder()
			handler.RetrieveBatch(headRR, headReq)
			if headRR.Code != http.StatusOK || headRR.Body.Len() != 0 || headRR.Header().Get("Content-Length") == "" {
				t.Errorf("HEAD check failed: status=%d len=%d cl=%q", headRR.Code, headRR.Body.Len(), headRR.Header().Get("Content-Length"))
			}
		})
	}
}

func TestBatchHandler_AcceptMediaParamNegotiation(t *testing.T) {
	handler := setupTestHandler()
	storeBatchForTenant(t, handler, common.DefaultTenantID, &openai.Batch{
		ID: "batch_neg_1",
		BatchSpec: openai.BatchSpec{
			Object: "batch", Endpoint: openai.EndpointChatCompletions,
			InputFileID: "file_neg_1", CompletionWindow: "24h", CreatedAt: 1700000000,
		},
		BatchStatusInfo: openai.BatchStatusInfo{Status: openai.BatchStatusCompleted},
	})
	rows := []struct {
		name   string
		accept string
		wantCT string
	}{
		{name: "iso-8859-1 html discarded", accept: "text/html;charset=iso-8859-1, application/json;q=0.8", wantCT: "application/json"},
		{name: "utf-8 charset before q=0 excludes bare html", accept: "text/html;q=0.9, text/html;charset=UTF-8;q=0, application/json;q=0.5", wantCT: "application/json"},
		{name: "q=0 before utf-8 charset excludes bare html", accept: "text/html;q=0.9, text/html;q=0;charset=UTF-8, application/json;q=0.5", wantCT: "application/json"},
		{name: "iso-8859-1 q=0 discarded bare html wins", accept: "text/html;charset=iso-8859-1;q=0, text/html;q=1, application/json;q=0.8", wantCT: "text/html; charset=utf-8"},
		{name: "mixed bare and charset json prefers bare q=1", accept: "text/html;q=0.5, application/json;q=1, application/json;charset=utf-8;q=0", wantCT: "application/json"},
		{name: "mixed bare and q=0 before charset json prefers bare q=1", accept: "text/html;q=0.5, application/json;q=1, application/json;q=0;charset=utf-8", wantCT: "application/json"},
		{name: "mixed bare and charset application wildcard prefers bare q=1", accept: "text/html;q=0.5, application/*;q=1, application/*;charset=utf-8;q=0", wantCT: "application/json"},
		{name: "mixed bare and charset any wildcard prefers bare q=1", accept: "text/html;q=0.5, */*;q=1, */*;charset=utf-8;q=0", wantCT: "application/json"},
	}
	endpoints := []struct {
		name   string
		target string
		call   func(http.ResponseWriter, *http.Request)
	}{
		{name: "ListBatches", target: "/v1/batches", call: handler.ListBatches},
		{name: "RetrieveBatch", target: "/v1/batches/batch_neg_1", call: handler.RetrieveBatch},
	}
	for _, ep := range endpoints {
		for _, tc := range rows {
			t.Run(ep.name+"/"+tc.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, ep.target, nil)
				if ep.name == "RetrieveBatch" {
					req.SetPathValue(common.PathParamBatchID, "batch_neg_1")
				}
				req.Header.Set("Accept", tc.accept)
				rr := httptest.NewRecorder()
				ep.call(rr, req)
				if rr.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200", rr.Code)
				}
				if got := rr.Header().Get("Content-Type"); got != tc.wantCT {
					t.Errorf("Content-Type = %q, want %q", got, tc.wantCT)
				}
				if got := rr.Header().Get("Vary"); got != "Accept" {
					t.Errorf("Vary = %q, want Accept", got)
				}
			})
		}
	}
}

func TestBatchHandler_HTMLErrorPages(t *testing.T) {
	handler := setupTestHandler()
	cases := []struct {
		name      string
		status    int
		msg       string
		wantRetry bool
		wantBadge string
	}{
		{name: "400 bad request", status: http.StatusBadRequest, msg: "invalid limit parameter", wantBadge: "badge-failed"},
		{name: "404 not found", status: http.StatusNotFound, msg: "Batch with ID batch_x not found", wantBadge: "badge-failed"},
		{name: "500 internal error", status: http.StatusInternalServerError, msg: "Internal Server Error", wantRetry: true, wantBadge: "badge-failed"},
		{name: "502 bad gateway", status: http.StatusBadGateway, msg: "Bad Gateway", wantRetry: true, wantBadge: "badge-expired"},
		{name: "503 unavailable", status: http.StatusServiceUnavailable, msg: "Service temporarily unavailable", wantRetry: true, wantBadge: "badge-expired"},
		{name: "504 gateway timeout", status: http.StatusGatewayTimeout, msg: "Gateway Timeout", wantRetry: true, wantBadge: "badge-expired"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/batches/batch_x", nil)
			req.Header.Set("Accept", browserAcceptHeader)
			rr := httptest.NewRecorder()
			handler.htmlRenderer.renderError(rr, req, openai.NewAPIError(tc.status, "", tc.msg, nil))

			if rr.Code != tc.status {
				t.Fatalf("status = %d, want %d", rr.Code, tc.status)
			}
			assertCommonHTMLSecurity(t, rr, false)
			body := rr.Body.String()
			assertReadOnlyNoInline(t, body)
			if !strings.Contains(body, tc.msg) {
				t.Errorf("error HTML missing message %q", tc.msg)
			}
			if !strings.Contains(body, tc.wantBadge) {
				t.Errorf("error HTML missing badge class %q", tc.wantBadge)
			}
			if !strings.Contains(body, `href="/v1/batches"`) {
				t.Errorf("error HTML missing Back to Batches link")
			}
			hasRetry := strings.Contains(body, ">Retry</a>")
			if hasRetry != tc.wantRetry {
				t.Errorf("error HTML Retry link = %t, want %t", hasRetry, tc.wantRetry)
			}
		})
	}

	t.Run("ListBatches 400 invalid params return HTML", func(t *testing.T) {
		for _, target := range []string{"/v1/batches?limit=abc", "/v1/batches?limit=0", "/v1/batches?after=bad_cursor"} {
			req := httptest.NewRequest(http.MethodGet, target, nil)
			req.Header.Set("Accept", browserAcceptHeader)
			rr := httptest.NewRecorder()
			handler.ListBatches(rr, req)
			if rr.Code != http.StatusBadRequest {
				t.Errorf("%s: status = %d, want 400", target, rr.Code)
			}
			assertCommonHTMLSecurity(t, rr, false)
			if strings.Contains(rr.Body.String(), ">Retry</a>") {
				t.Errorf("%s: 400 page should not show Retry link", target)
			}
		}
	})

	t.Run("DB failures return generic 500 HTML on ListBatches and RetrieveBatch", func(t *testing.T) {
		failHandler := setupTestHandler()
		failHandler.clients.BatchDB = &failingBatchDB{
			MockDBClient: failHandler.clients.BatchDB.(*mockapi.MockDBClient[dbapi.BatchItem, dbapi.BatchQuery]),
			err:          errors.New("secret postgres password leak"),
		}
		for _, tc := range []struct {
			name   string
			target string
			call   func(http.ResponseWriter, *http.Request)
		}{
			{name: "ListBatches", target: "/v1/batches", call: failHandler.ListBatches},
			{name: "RetrieveBatch", target: "/v1/batches/batch_err", call: failHandler.RetrieveBatch},
		} {
			req := httptest.NewRequest(http.MethodGet, tc.target, nil)
			if tc.name == "RetrieveBatch" {
				req.SetPathValue(common.PathParamBatchID, "batch_err")
			}
			req.Header.Set("Accept", browserAcceptHeader)
			rr := httptest.NewRecorder()
			tc.call(rr, req)
			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("%s: status = %d, want 500", tc.name, rr.Code)
			}
			assertCommonHTMLSecurity(t, rr, false)
			body := rr.Body.String()
			if !strings.Contains(body, "Internal Server Error") || strings.Contains(body, "postgres password") {
				t.Errorf("%s: unexpected 500 HTML body", tc.name)
			}
		}
	})
}

func TestBatchHandler_HTMLSecurityAndXSS(t *testing.T) {
	handler := setupTestHandler()
	evilID := `batch_../../secret<script>alert(1)</script>`
	evilFile := `../../secret" onclick="alert(1)`
	evilParam := `javascript:alert(1)`
	b := &openai.Batch{
		ID: evilID,
		BatchSpec: openai.BatchSpec{
			Object:           "batch",
			Endpoint:         openai.Endpoint(`<img src=x onerror=alert(1)>`),
			InputFileID:      `file_<script>alert(1)</script>`,
			CompletionWindow: "24h",
			CreatedAt:        1700000000,
			Metadata:         map[string]string{`<script>k</script>`: `" onclick="alert(1)`},
		},
		BatchStatusInfo: openai.BatchStatusInfo{
			Status:       openai.BatchStatusCompleted,
			Model:        `<svg onload=alert(1)>`,
			OutputFileID: &evilFile,
			ErrorFileID:  &evilParam,
			Errors: &openai.BatchErrors{
				Object: "list",
				Data: []openai.BatchError{
					{Code: `<b>err</b>`, Message: `<script>alert(1)</script>`, Param: &evilParam},
				},
			},
		},
	}
	storeBatchForTenant(t, handler, common.DefaultTenantID, b)

	// Detail view XSS check
	detailReq := httptest.NewRequest(http.MethodGet, "/v1/batches/placeholder", nil)
	detailReq.SetPathValue(common.PathParamBatchID, evilID)
	detailReq.Header.Set("Accept", browserAcceptHeader)
	detailRR := httptest.NewRecorder()
	handler.RetrieveBatch(detailRR, detailReq)
	if detailRR.Code != http.StatusOK {
		t.Fatalf("detail status = %d, want 200", detailRR.Code)
	}
	assertCommonHTMLSecurity(t, detailRR, false)
	detailBody := detailRR.Body.String()
	detailLower := strings.ToLower(detailBody)
	for _, forbidden := range []string{"<form", "style=\"", "innerhtml", "/cancel", `onclick="alert(1)`, `href="javascript:`, "<script>alert(1)</script>", "<img src=x", "<svg onload=", "<b>err</b>"} {
		if strings.Contains(detailLower, forbidden) {
			t.Errorf("detail HTML leaked forbidden/unescaped payload %q", forbidden)
		}
	}
	wantOutURL := "/v1/files/" + url.PathEscape(evilFile) + "/content"
	if !strings.Contains(detailBody, `href="`+wantOutURL+`"`) {
		t.Errorf("detail HTML missing PathEscaped output file URL %q", wantOutURL)
	}
	wantErrURL := "/v1/files/" + url.PathEscape(evilParam) + "/content"
	if !strings.Contains(detailBody, `href="`+wantErrURL+`"`) {
		t.Errorf("detail HTML missing PathEscaped error file URL %q", wantErrURL)
	}
	if !strings.Contains(detailBody, "&#34; onclick=&#34;alert(1)") {
		t.Errorf("detail HTML expected escaped attribute quotes for malicious payload")
	}

	// Active running batch with special characters in batch.ID checks attribute escaping & static script.
	runningEvilID := `batch_a" onclick="alert(1)<script>/../x`
	storeBatchForTenant(t, handler, common.DefaultTenantID, &openai.Batch{
		ID: runningEvilID,
		BatchSpec: openai.BatchSpec{
			Object: "batch", Endpoint: openai.EndpointChatCompletions,
			InputFileID: "file_run_evil", CompletionWindow: "24h", CreatedAt: 1700000000,
		},
		BatchStatusInfo: openai.BatchStatusInfo{Status: openai.BatchStatusInProgress},
	})
	runReq := httptest.NewRequest(http.MethodGet, "/v1/batches/placeholder", nil)
	runReq.SetPathValue(common.PathParamBatchID, runningEvilID)
	runReq.Header.Set("Accept", browserAcceptHeader)
	runRR := httptest.NewRecorder()
	handler.RetrieveBatch(runRR, runReq)
	if runRR.Code != http.StatusOK {
		t.Fatalf("running detail status = %d, want 200", runRR.Code)
	}
	assertCommonHTMLSecurity(t, runRR, true)
	runBody := runRR.Body.String()
	wantPoll := "/v1/batches/" + url.PathEscape(runningEvilID)
	if !strings.Contains(runBody, `data-poll-url="`+wantPoll+`"`) {
		t.Errorf("running detail HTML missing PathEscaped data-poll-url %q", wantPoll)
	}
	if !strings.Contains(runBody, `data-batch-id="batch_a&#34; onclick=&#34;alert(1)&lt;script&gt;/../x"`) {
		t.Errorf("running detail HTML missing escaped data-batch-id")
	}
	for _, marker := range []string{"new Set(", "formatOptionalTimestamp", "parseSnapshot"} {
		if !strings.Contains(runBody, marker) {
			t.Errorf("running detail HTML missing %q", marker)
		}
	}
	if idx := strings.Index(runBody, "<script "); idx >= 0 {
		if strings.Contains(runBody[idx:], "batch_a") || strings.Contains(runBody[idx:], "onclick=") {
			t.Errorf("running detail script tag must stay static without interpolated batch ID")
		}
	}

	// List view XSS check (malicious cursor & batch fields)
	listReq := httptest.NewRequest(http.MethodGet, "/v1/batches?after=batch_%3Cscript%3Ealert(1)%3C/script%3E&order=%22onclick%3D1", nil)
	listReq.Header.Set("Accept", browserAcceptHeader)
	listRR := httptest.NewRecorder()
	handler.ListBatches(listRR, listReq)
	if listRR.Code != http.StatusOK {
		t.Fatalf("list status = %d, want 200", listRR.Code)
	}
	assertCommonHTMLSecurity(t, listRR, false)
	listBody := listRR.Body.String()
	listLower := strings.ToLower(listBody)
	for _, forbidden := range []string{"<form", "style=\"", "innerhtml", "/cancel", `onclick="`, "<script>alert(1)</script>"} {
		if strings.Contains(listLower, forbidden) {
			t.Errorf("list HTML leaked forbidden/unescaped payload %q", forbidden)
		}
	}
}

func TestBatchHandler_HTMLAuthAndTenantIsolation(t *testing.T) {
	const (
		tenantHeader = "X-MaaS-Username"
		proxyToken   = "secret-proxy-token"
	)
	config := &common.ServerConfig{
		InputHeaders: map[string]string{common.InputHeaderKeyTenant: tenantHeader},
		ProxyToken:   proxyToken,
	}
	handler := setupTestHandlerWithConfig(config)
	storeBatchForTenant(t, handler, "tenant-a", &openai.Batch{
		ID: "batch_secret_a",
		BatchSpec: openai.BatchSpec{
			Object:           "batch",
			Endpoint:         openai.EndpointChatCompletions,
			InputFileID:      "file_a",
			CompletionWindow: "24h",
			CreatedAt:        1700000000,
		},
		BatchStatusInfo: openai.BatchStatusInfo{Status: openai.BatchStatusCompleted},
	})

	mux := http.NewServeMux()
	common.RegisterHandler(mux, handler,
		middleware.Recovery,
		middleware.NewRequestMiddleware(config),
		middleware.SecurityHeaders,
		middleware.NewProxyTokenMiddleware(config),
		middleware.RequireTenant,
	)

	tests := []struct {
		name            string
		path            string
		token           string
		tenant          string
		accept          string
		wantStatus      int
		wantContentType string
		wantContain     []string
		wantAbsent      []string
	}{
		{
			name:            "missing proxy token returns 401 JSON",
			path:            "/v1/batches",
			tenant:          "tenant-a",
			accept:          browserAcceptHeader,
			wantStatus:      http.StatusUnauthorized,
			wantContentType: "application/json",
		},
		{
			name:            "wrong proxy token returns 401 JSON",
			path:            "/v1/batches",
			token:           "bad-token",
			tenant:          "tenant-a",
			accept:          browserAcceptHeader,
			wantStatus:      http.StatusUnauthorized,
			wantContentType: "application/json",
		},
		{
			name:            "missing tenant returns 401 JSON",
			path:            "/v1/batches",
			token:           proxyToken,
			accept:          browserAcceptHeader,
			wantStatus:      http.StatusUnauthorized,
			wantContentType: "application/json",
		},
		{
			name:            "cross-tenant HTML detail returns non-enumerating 404 HTML",
			path:            "/v1/batches/batch_secret_a",
			token:           proxyToken,
			tenant:          "tenant-b",
			accept:          browserAcceptHeader,
			wantStatus:      http.StatusNotFound,
			wantContentType: "text/html; charset=utf-8",
			wantContain:     []string{"Batch with ID batch_secret_a not found"},
			wantAbsent:      []string{"file_a"},
		},
		{
			name:            "tenant-b HTML list excludes tenant-a batch",
			path:            "/v1/batches",
			token:           proxyToken,
			tenant:          "tenant-b",
			accept:          browserAcceptHeader,
			wantStatus:      http.StatusOK,
			wantContentType: "text/html; charset=utf-8",
			wantContain:     []string{"No batches found for this page."},
			wantAbsent:      []string{"batch_secret_a"},
		},
		{
			name:            "tenant-a HTML detail succeeds with non-duplicated security headers",
			path:            "/v1/batches/batch_secret_a",
			token:           proxyToken,
			tenant:          "tenant-a",
			accept:          browserAcceptHeader,
			wantStatus:      http.StatusOK,
			wantContentType: "text/html; charset=utf-8",
			wantContain:     []string{"batch_secret_a", "file_a"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			if tc.token != "" {
				req.Header.Set(common.DefaultProxyTokenHeader, tc.token)
			}
			if tc.tenant != "" {
				req.Header.Set(tenantHeader, tc.tenant)
			}
			req.Header.Set("Accept", tc.accept)
			rr := httptest.NewRecorder()
			mux.ServeHTTP(rr, req)

			if rr.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d; body=%s", rr.Code, tc.wantStatus, rr.Body.String())
			}
			if got := rr.Header().Get("Content-Type"); got != tc.wantContentType {
				t.Errorf("Content-Type = %q, want %q", got, tc.wantContentType)
			}
			if tc.wantContentType == "text/html; charset=utf-8" {
				assertCommonHTMLSecurity(t, rr, false)
			}
			body := rr.Body.String()
			for _, want := range tc.wantContain {
				if !strings.Contains(body, want) {
					t.Errorf("body missing %q", want)
				}
			}
			for _, absent := range tc.wantAbsent {
				if strings.Contains(body, absent) {
					t.Errorf("body unexpectedly contains %q", absent)
				}
			}
		})
	}
}
