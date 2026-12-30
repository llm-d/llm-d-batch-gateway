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
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/google/uuid"

	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/common"
	dbapi "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	mockdb "github.com/llm-d/llm-d-batch-gateway/internal/database/mock"
	fsapi "github.com/llm-d/llm-d-batch-gateway/internal/files_store/api"
	fsclient "github.com/llm-d/llm-d-batch-gateway/internal/files_store/fs"
	mockfiles "github.com/llm-d/llm-d-batch-gateway/internal/files_store/mock"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/ptr"
)

type hookFilesClient struct {
	fsapi.BatchFilesClient
	retrieved  atomic.Int64
	onRetrieve func(context.Context, string, string) (io.ReadCloser, *fsapi.BatchFileMetadata, error)
}

func (c *hookFilesClient) Retrieve(ctx context.Context, key, folder string) (io.ReadCloser, *fsapi.BatchFileMetadata, error) {
	c.retrieved.Add(1)
	return c.onRetrieve(ctx, key, folder)
}

type countingReader struct {
	io.Reader
	atomic.Int64
}

func (r *countingReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.Add(int64(n))
	return n, err
}

type hookReadResultsStore struct {
	*mockdb.MockResumableStore
	onResolve func()
	listPlans atomic.Int64
	metaErr   error
}

func (s *hookReadResultsStore) GetBatchResultsMeta(ctx context.Context, id, tenant string) (*dbapi.BatchResultsMeta, error) {
	meta, err := s.MockResumableStore.GetBatchResultsMeta(ctx, id, tenant)
	return meta, errors.Join(err, s.metaErr)
}

func (s *hookReadResultsStore) ReadBatchResultsPage(ctx context.Context, id, tenant string,
	resolve func(*dbapi.BatchResultsMeta) (dbapi.BatchResultsPageQuery, error)) (*dbapi.BatchResultsPage, error) {
	return s.MockResumableStore.ReadBatchResultsPage(ctx, id, tenant, func(meta *dbapi.BatchResultsMeta) (dbapi.BatchResultsPageQuery, error) {
		s.onResolve()
		plan, err := resolve(meta)
		if plan.List {
			s.listPlans.Add(1)
		}
		return plan, err
	})
}

type partialResultsTestEnv struct {
	ctx     context.Context
	now     time.Time
	handler *BatchAPIHandler
	batchDB *mockdb.MockDBClient[dbapi.BatchItem, dbapi.BatchQuery]
	store   *hookReadResultsStore
	files   *hookFilesClient
}

func newPartialResultsTestEnv(t *testing.T, enabled bool, maxBytes int64) *partialResultsTestEnv {
	h := setupTestHandlerWithConfig(&common.ServerConfig{BatchAPI: common.BatchAPIConfig{PartialResultsEnabled: enabled, PartialResultsMaxBytes: maxBytes}})
	e := &partialResultsTestEnv{ctx: t.Context(), now: time.Unix(1800000000, 0), handler: h,
		batchDB: h.clients.BatchDB.(*mockdb.MockDBClient[dbapi.BatchItem, dbapi.BatchQuery]),
		store:   &hookReadResultsStore{MockResumableStore: mockdb.NewMockResumableStore(), onResolve: func() {}},
		files:   &hookFilesClient{BatchFilesClient: mockfiles.NewMockBatchFilesClient(t.TempDir())}}
	e.files.onRetrieve = e.files.BatchFilesClient.Retrieve
	e.batchDB.Now = func() time.Time { return e.now }
	e.store.Now = e.batchDB.Now
	e.store.BindBatchDB(e.batchDB)
	h.clients.Resumable, h.clients.File = e.store, e.files
	return e
}

func require(t *testing.T, ok bool, detail ...any) {
	t.Helper()
	if !ok {
		t.Fatal(detail...)
	}
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	require(t, err == nil, err)
}

func reqIDFor(id, custom string) string {
	return "batch_req_" + uuid.NewSHA1(uuid.NameSpaceOID, []byte(id+"\x00"+custom)).String()
}

func (e *partialResultsTestEnv) seedBatch(t *testing.T, id, tenant string, status openai.BatchStatus, partial bool, retention int64) dbapi.BatchItem {
	t.Helper()
	item := &dbapi.BatchItem{BaseIndexes: dbapi.BaseIndexes{ID: id, TenantID: tenant}, ResultsRetentionSeconds: retention}
	item.Spec = []byte(fmt.Sprintf(`{"partial_results":%t}`, partial))
	item.Status = []byte(fmt.Sprintf(`{"status":%q}`, status))
	requireNoError(t, e.batchDB.DBStore(e.ctx, item))
	return *item
}

func (e *partialResultsTestEnv) publishedEntry(t *testing.T, id, tenant string, ord int64, customID, text string, isErr bool) dbapi.ResumableActivationEntry {
	t.Helper()
	requestID := reqIDFor(id, customID)
	folder, err := ucom.GetFolderNameByTenantID(tenant)
	requireNoError(t, err)
	key := fmt.Sprintf("results/%s/%s.jsonl", id, requestID)
	body := fmt.Sprintf(`"response":{"status_code":200,"request_id":"srv-1","body":{"text":%q}},"error":null`, text)
	if isErr {
		body = fmt.Sprintf(`"response":null,"error":{"code":"model_not_found","message":%q}`, text)
	}
	line := fmt.Sprintf(`{"id":%q,"custom_id":%q,%s}`+"\n", requestID, customID, body)
	_, err = e.files.Store(e.ctx, key, folder, 0, 0, strings.NewReader(line))
	requireNoError(t, err)
	return dbapi.ResumableActivationEntry{RequestID: requestID, Ordinal: ord, CustomID: customID, Status: "failed",
		ResultKey: key, ResultBytes: int64(len(line)), ResultSHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(line)))}
}

func (e *partialResultsTestEnv) seedActivated(t *testing.T, id, tenant string, status openai.BatchStatus, entries ...dbapi.ResumableActivationEntry) {
	t.Helper()
	item := e.seedBatch(t, id, tenant, openai.BatchStatusValidating, true, 3600)
	e.store.SeedBatch(id, "proc-1", 1)
	requireNoError(t, e.store.ActivateResumableBatch(e.ctx, &dbapi.ResumableActivation{
		BatchID: id, ProcessorID: "proc-1", Epoch: 1, LeaseTTL: 5 * time.Minute, Entries: entries}))
	switch status {
	case openai.BatchStatusInProgress:
		item.Status = []byte(`{"status":"in_progress"}`)
		requireNoError(t, e.batchDB.DBUpdate(e.ctx, &item, nil))
	case openai.BatchStatusCompleted:
		e.store.SetBatchStatus(id, "finalizing")
		requireNoError(t, e.store.FinalizeResumableBatch(e.ctx, &dbapi.ResumableFinalization{
			BatchID: id, ProcessorID: "proc-1", Epoch: 1, ExpectedStatus: "finalizing", Status: []byte(`{"status":"completed"}`)}))
	}
}

func (e *partialResultsTestEnv) callResults(id, tenant, query string) *httptest.ResponseRecorder {
	ctx := context.WithValue(e.ctx, common.TenantIDKey, tenant)
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/v1/batches/"+id+"/results?"+query, nil)
	req.SetPathValue(common.PathParamBatchID, id)
	rr := httptest.NewRecorder()
	e.handler.ListBatchResults(rr, req)
	return rr
}

func decodeJSON[T any](t *testing.T, rr *httptest.ResponseRecorder, status int) T {
	t.Helper()
	require(t, rr.Code == status, "want HTTP", status, "got", rr.Code, rr.Body)
	var v T
	requireNoError(t, json.Unmarshal(rr.Body.Bytes(), &v))
	return v
}

func assertAPIError(t *testing.T, rr *httptest.ResponseRecorder, status int, code, param string) string {
	t.Helper()
	e := decodeJSON[openai.ErrorResponse](t, rr, status).Error
	require(t, ptr.Deref(e.Code) == code && ptr.Deref(e.Param) == param, "expected code", code, "param", param, "got", rr.Body)
	require(t, status != 400 || e.Type == "invalid_request_error", "unexpected error type", rr.Body)
	return rr.Body.String()
}

func TestCreateBatch_PartialResultsValidation(t *testing.T) {
	const base = `{"input_file_id":"file_1","endpoint":"/v1/chat/completions","completion_window":"24h","partial_results":true`
	const expiry = `,"output_expires_after":{"anchor":"created_at","seconds":3600}`
	for _, tc := range []struct {
		enabled          bool
		extra, wantParam string
	}{{false, expiry, "partial_results"}, {true, "", "output_expires_after"}, {true, expiry, ""}} {
		env := newPartialResultsTestEnv(t, tc.enabled, 16<<20)
		file := &dbapi.FileItem{BaseIndexes: dbapi.BaseIndexes{ID: "file_1", TenantID: "tenant-a"}, Purpose: "batch"}
		requireNoError(t, env.handler.clients.FileDB.DBStore(env.ctx, file))
		ctx := context.WithValue(env.ctx, common.TenantIDKey, "tenant-a")
		rr := httptest.NewRecorder()
		env.handler.CreateBatch(rr, httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/batches", strings.NewReader(base+tc.extra+"}")))
		if tc.wantParam != "" {
			assertAPIError(t, rr, 400, "", tc.wantParam)
			continue
		}
		batch := decodeJSON[openai.Batch](t, rr, 200)
		items, _, _, err := env.batchDB.DBGet(ctx, &dbapi.BatchQuery{BaseQuery: dbapi.BaseQuery{IDs: []string{batch.ID}}}, true, 0, 1)
		require(t, err == nil && batch.PartialResults && len(items) == 1 && items[0].ResultsRetentionSeconds == 3600, "expected 3600s retention", rr.Body, items, err)
	}
}

func TestListBatchResults_LateCommitOutOfOrderAndResume(t *testing.T) {
	const id, tenant = "batch_late", "tenant-a"
	env := newPartialResultsTestEnv(t, true, 16<<20)
	rej := env.publishedEntry(t, id, tenant, 0, "c-0", "bad model", true)
	rej.ErrorCode = "model_not_found"
	id1, id5 := reqIDFor(id, "c-1"), reqIDFor(id, "c-5")
	env.seedActivated(t, id, tenant, openai.BatchStatusInProgress, rej,
		dbapi.ResumableActivationEntry{RequestID: id1, Ordinal: 1, CustomID: "c-1", Status: "pending"},
		dbapi.ResumableActivationEntry{RequestID: id5, Ordinal: 5, CustomID: "c-5", Status: "pending"})
	rr := env.callResults(id, tenant, "limit=10")
	p := decodeJSON[openai.ListBatchResultsResponse](t, rr, 200)
	require(t, len(p.Data) == 1 && p.Data[0].ID == rej.RequestID && ptr.Deref(p.LastID) == rej.RequestID, "unexpected rejection page", p)
	require(t, p.BatchStatus == openai.BatchStatusInProgress && !p.HasMore, "unexpected status or has_more", p)
	for _, key := range []string{"result_key", "publication_seq", "ordinal", "submitted_by", "epoch", "folder"} {
		require(t, !strings.Contains(rr.Body.String(), `"`+key+`"`), "leaked", key, rr.Body)
	}

	commit := func(entry dbapi.ResumableActivationEntry, want bool, seq int64) {
		t.Helper()
		ok, err := env.store.CheckpointEntryResult(env.ctx, id, entry.RequestID, "proc-1", 1, &dbapi.ResumableResult{
			Status: dbapi.ResumableEntryCompleted, ResultKey: entry.ResultKey, ResultBytes: entry.ResultBytes, ResultSHA256: entry.ResultSHA256})
		requireNoError(t, err)
		got, err := env.store.FindEntryByRequestID(env.ctx, id, entry.RequestID)
		require(t, ok == want && err == nil && got != nil && got.PublicationSeq == seq, "checkpoint", entry.CustomID, "want", want, seq, "got", ok, got, err)
	}
	after := func(cursor string, want ...string) {
		t.Helper()
		page := decodeJSON[openai.ListBatchResultsResponse](t, env.callResults(id, tenant, "after="+cursor+"&limit=10"), 200)
		match := func(r openai.BatchResultRecord, id string) bool { return r.ID == id }
		require(t, slices.EqualFunc(page.Data, want, match), "after", cursor, "got", page.Data, "want", want)
	}
	fast := env.publishedEntry(t, id, tenant, 5, "c-5", "fast", false)
	commit(fast, true, 2)
	after(*p.LastID, id5)
	commit(fast, false, 2)
	commit(env.publishedEntry(t, id, tenant, 1, "c-1", "slow", false), true, 3)
	after(id5, id1)
	after(rej.RequestID, id5, id1)
}

func TestListBatchResults_AuthZCursorAndEmptyStates(t *testing.T) {
	const id, tenant = "batch_a", "tenant-a"
	env := newPartialResultsTestEnv(t, true, 16<<20)
	pub := env.publishedEntry(t, id, tenant, 0, "pub", "ok", false)
	pending := dbapi.ResumableActivationEntry{RequestID: reqIDFor(id, "unpub"), Ordinal: 1, CustomID: "unpub", Status: "pending"}
	env.seedActivated(t, id, tenant, openai.BatchStatusInProgress, pub, pending)
	other := env.publishedEntry(t, "other", tenant, 0, "pub", "ok", false)
	foreign := env.publishedEntry(t, "batch_b", "tenant-b", 0, "pub", "ok", false)
	env.seedActivated(t, "other", tenant, openai.BatchStatusInProgress, other)
	env.seedActivated(t, "batch_b", "tenant-b", openai.BatchStatusInProgress, foreign)
	env.seedBatch(t, "no_opt", tenant, openai.BatchStatusInProgress, false, 0)
	assertAPIError(t, env.callResults("", tenant, ""), 400, "", "")
	assertAPIError(t, env.callResults(id, "tenant-b", ""), 404, "", "")
	assertAPIError(t, env.callResults("no_opt", tenant, ""), 409, "partial_results_not_enabled", "")

	baseline := assertAPIError(t, env.callResults(id, tenant, "after="), 400, "invalid_cursor", "after")
	upper := batchReqIDPrefix + strings.ToUpper(strings.TrimPrefix(pub.RequestID, batchReqIDPrefix))
	for _, cursor := range []string{"0", "5", "not-a-cursor", upper, "%ZZ", "one;two", pub.RequestID + "&after=" + pub.RequestID,
		reqIDFor(id, "unknown"), other.RequestID, foreign.RequestID, pending.RequestID} {
		body := assertAPIError(t, env.callResults(id, tenant, "after="+cursor), 400, "invalid_cursor", "after")
		require(t, body == baseline, "non-uniform cursor error for", cursor, body, "want", baseline)
	}
	for _, limit := range []string{"0", "101", "-1", "+5", "%205", "abc", "1&limit=2"} {
		assertAPIError(t, env.callResults(id, tenant, "limit="+limit), 400, "", "limit")
	}
	assertAPIError(t, env.callResults(id, tenant, "limit=1&limit=%ZZ"), 400, "", "")
	for _, status := range []openai.BatchStatus{"validating", "in_progress", "cancelling", "finalizing"} {
		batchID := "empty_" + string(status)
		env.seedBatch(t, batchID, tenant, status, true, 3600)
		rr := env.callResults(batchID, tenant, "")
		p := decodeJSON[openai.ListBatchResultsResponse](t, rr, 200)
		require(t, strings.Contains(rr.Body.String(), `"data":[]`) && len(p.Data) == 0, "expected empty array", rr.Body)
		require(t, p.FirstID == nil && p.LastID == nil && !p.HasMore && p.BatchStatus == status, "expected empty page for", status, rr.Body)
	}
	env.handler.config.BatchAPI.PartialResultsEnabled = false
	assertAPIError(t, env.callResults(id, tenant, ""), 404, "", "")
}

func TestListBatchResults_ExpiryAndByteCap(t *testing.T) {
	const id, tenant = "batch_a", "tenant-a"
	seedPair := func(t *testing.T, env *partialResultsTestEnv, status openai.BatchStatus) {
		env.seedActivated(t, id, tenant, status,
			env.publishedEntry(t, id, tenant, 0, "r0", strings.Repeat("a", 150), false), env.publishedEntry(t, id, tenant, 1, "r1", strings.Repeat("b", 150), false))
	}
	t.Run("expiry before cursor, non-extension, and pre-activation fail", func(t *testing.T) {
		env := newPartialResultsTestEnv(t, true, 16<<20)
		seedPair(t, env, openai.BatchStatusCompleted)
		want := env.now.Unix() + 3600
		env.now = env.now.Add(30 * time.Minute)
		decodeJSON[openai.ListBatchResultsResponse](t, env.callResults(id, tenant, ""), 200)
		meta, err := env.store.GetBatchResultsMeta(env.ctx, id, tenant)
		require(t, err == nil && meta != nil && meta.ResultsExpiresAt == want, "expiry changed after poll", meta, err)
		env.now = env.now.Add(30 * time.Minute)
		requireNoError(t, env.store.DeleteBatchEntries(env.ctx, id))
		requireNoError(t, env.store.MarkBatchResultsPurged(env.ctx, id))
		env.store.listPlans.Store(0)
		for _, q := range []string{"after=123", "after=%ZZ", "after=one;two", "limit=1&limit=%ZZ"} {
			assertAPIError(t, env.callResults(id, tenant, q), 410, "results_expired", "")
		}
		require(t, env.store.listPlans.Load() == 0, "queried entries after expiry")
		item := env.seedBatch(t, "pre_fail", tenant, openai.BatchStatusValidating, true, 3600)
		item.Status = []byte(`{"status":"failed"}`)
		requireNoError(t, env.batchDB.DBUpdate(env.ctx, &item, nil))
		p := decodeJSON[openai.ListBatchResultsResponse](t, env.callResults(item.ID, tenant, ""), 200)
		require(t, ptr.Deref(p.ResultsExpiresAt) == env.now.Unix()+3600 && len(p.Data) == 0, "pre-activation failure", p)
	})
	t.Run("os.ErrNotExist race rechecks expiry and propagates recheck error", func(t *testing.T) {
		env := newPartialResultsTestEnv(t, true, 16<<20)
		env.seedActivated(t, id, tenant, openai.BatchStatusCompleted, env.publishedEntry(t, id, tenant, 0, "r0", "ok", false))
		now := env.now
		env.files.onRetrieve = func(context.Context, string, string) (io.ReadCloser, *fsapi.BatchFileMetadata, error) {
			env.now = now.Add(3601 * time.Second)
			return nil, nil, os.ErrNotExist
		}
		assertAPIError(t, env.callResults(id, tenant, "limit=1"), 410, "results_expired", "")
		env.now = now
		env.store.metaErr = errors.New("transient db error")
		assertAPIError(t, env.callResults(id, tenant, "limit=1"), 500, "", "")
	})
	t.Run("snapshot prevents concurrent GC purge", func(t *testing.T) {
		env := newPartialResultsTestEnv(t, true, 16<<20)
		seedPair(t, env, openai.BatchStatusCompleted)
		started, done := make(chan struct{}), make(chan error, 1)
		env.store.onResolve = sync.OnceFunc(func() {
			go func() {
				close(started)
				done <- errors.Join(env.store.DeleteBatchEntries(env.ctx, id), env.store.MarkBatchResultsPurged(env.ctx, id))
			}()
			<-started
			runtime.Gosched() // Let GC contend for the lock before listing.
		})
		q := "after=" + reqIDFor(id, "r0") + "&limit=10"
		p := decodeJSON[openai.ListBatchResultsResponse](t, env.callResults(id, tenant, q), 200)
		select {
		case err := <-done:
			requireNoError(t, err)
		case <-time.After(5 * time.Second):
			t.Fatal("concurrent purge timed out")
		}
		require(t, len(p.Data) == 1 && p.Data[0].ID == reqIDFor(id, "r1"), "inconsistent snapshot", p)
		assertAPIError(t, env.callResults(id, tenant, q), 410, "results_expired", "")
	})
	t.Run("pre-trim by ResultBytes before Retrieve and overflow boundaries", func(t *testing.T) {
		env := newPartialResultsTestEnv(t, true, 100)
		seedPair(t, env, openai.BatchStatusValidating)
		p := decodeJSON[openai.ListBatchResultsResponse](t, env.callResults(id, tenant, "limit=10"), 200)
		require(t, len(p.Data) == 1 && p.Data[0].ID == reqIDFor(id, "r0") && p.HasMore, "unexpected truncated page", p)
		require(t, env.files.retrieved.Load() == 1, "expected a single fetch, got", env.files.retrieved.Load())
		const max = math.MaxInt64
		for _, tc := range []struct{ a, b, limit, want int64 }{
			{max - 1, 1, max, 2}, {max - 1, 2, max, 1}, {50, 50, 100, 2}, {200, 1, 100, 1},
		} {
			got, trimmed, err := trimEntriesByByteCap([]*dbapi.ResumableEntry{{ResultBytes: tc.a}, {ResultBytes: tc.b}}, tc.limit)
			require(t, err == nil && trimmed == (tc.want == 1) && int64(len(got)) == tc.want, "trim", tc, "got", len(got), trimmed, err)
		}
		for _, n := range []int64{-1, 0, max} {
			_, _, err := trimEntriesByByteCap([]*dbapi.ResumableEntry{{ResultBytes: n}}, 100)
			require(t, err != nil, "accepted ResultBytes", n)
		}
	})
	t.Run("integrity validation and 1 MiB overlong stream bound", func(t *testing.T) {
		requestID := reqIDFor(id, "r0")
		valid := fmt.Sprintf(`{"id":"%s","custom_id":"r0","response":null,"error":null}`, requestID)
		for _, tc := range []struct {
			name, body, sha string
			size            int64
			fetch           bool
		}{
			{"zero", "{}", "", 0, false}, {"negative", "{}", "", -5, false}, {"overflow", "{}", "", math.MaxInt64, false},
			{"wrong SHA", valid, strings.Repeat("0", 64), 0, true}, {"truncated", valid, "", 999, true}, {"overlong", valid + "\nextra", "", 10, true},
			{"unknown field", strings.TrimSuffix(valid, "}") + `,"extra":1}`, "", 0, true}, {"trailing token", valid + "{}", "", 0, true},
			{"wrong id", strings.Replace(valid, requestID, "wrong", 1), "", 0, true},
			{"wrong custom_id", strings.Replace(valid, "r0", "wrong", 1), "", 0, true},
			{"1 MiB stream", strings.Repeat("x", 1<<20), "", 64, true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				env := newPartialResultsTestEnv(t, true, 16<<20)
				stream := &countingReader{Reader: strings.NewReader(tc.body)}
				env.files.onRetrieve = func(context.Context, string, string) (io.ReadCloser, *fsapi.BatchFileMetadata, error) {
					return io.NopCloser(stream), nil, nil
				}
				entry := dbapi.ResumableActivationEntry{RequestID: requestID, CustomID: "r0", Status: "failed", ResultKey: "results/" + id + "/" + requestID + ".jsonl",
					ResultBytes: tc.size, ResultSHA256: cmp.Or(tc.sha, fmt.Sprintf("%x", sha256.Sum256([]byte(tc.body))))}
				if tc.fetch {
					entry.ResultBytes = cmp.Or(tc.size, int64(len(tc.body)))
				}
				env.seedActivated(t, id, tenant, openai.BatchStatusInProgress, entry)
				assertAPIError(t, env.callResults(id, tenant, ""), 500, "", "")
				require(t, (env.files.retrieved.Load() > 0) == tc.fetch, "unexpected Retrieve count", env.files.retrieved.Load())
				require(t, !tc.fetch || stream.Load() <= entry.ResultBytes+1, "read", stream.Load(), "bytes for declared size", entry.ResultBytes)
			})
		}
	})
	t.Run("polling hot path emits zero INFO logs at verbosity 2", func(t *testing.T) {
		env := newPartialResultsTestEnv(t, true, 16<<20)
		store, err := fsclient.New(t.TempDir())
		requireNoError(t, err)
		env.files.BatchFilesClient, env.files.onRetrieve = store, store.Retrieve
		seedPair(t, env, openai.BatchStatusInProgress)
		var logged atomic.Int64
		env.ctx = logr.NewContext(env.ctx, funcr.New(func(_, _ string) { logged.Add(1) }, funcr.Options{Verbosity: 2}))
		decodeJSON[openai.ListBatchResultsResponse](t, env.callResults(id, tenant, "limit=10"), 200)
		require(t, logged.Load() == 0, "unexpected INFO logs", logged.Load())
	})
}
