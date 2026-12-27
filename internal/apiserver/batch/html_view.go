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
	"crypto/rand"
	"embed"
	"encoding/base64"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/common"
	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/logging"
)

//go:embed templates/*.html
var batchHTMLTemplatesFS embed.FS

const (
	htmlCSPStatic = "default-src 'none'; style-src 'nonce-%s'; script-src 'none'; connect-src 'none'; img-src 'none'; form-action 'none'; base-uri 'none'; frame-ancestors 'none'"
	htmlCSPPoll   = "default-src 'none'; style-src 'nonce-%s'; script-src 'nonce-%s'; connect-src 'self'; img-src 'none'; form-action 'none'; base-uri 'none'; frame-ancestors 'none'"
)

type batchHTMLRenderer struct {
	listTmpl, detailTmpl, errorTmpl *template.Template
	parseErr                        error
}
type batchListViewParams struct {
	Limit    int
	LimitSet bool
	After    string
}
type kvView struct{ Key, Value string }
type batchErrorView struct {
	Code, Message, Param string
	HasLine              bool
	Line                 int64
}
type batchRowView struct {
	ID, DetailURL, Status, StatusClass, Endpoint, Model, CreatedAt string
	Completed, Failed, Total, Processed                            int64
	OutputFileID, OutputDownloadURL, ErrorFileID, ErrorDownloadURL string
}
type batchListPageData struct {
	Title, Nonce, After, SelfURL, FirstURL, NextURL string
	Batches                                         []batchRowView
	Limit                                           int
}
type batchDetailPageData struct {
	Title, Nonce, ID, PollURL, Status, StatusClass, RenderedAtUTC  string
	Endpoint, Model, InputFileID, CompletionWindow                 string
	OutputFileID, OutputDownloadURL, ErrorFileID, ErrorDownloadURL string
	IsTerminal                                                     bool
	Completed, Failed, Remaining, Total, Processed                 int64
	JobErrors                                                      []batchErrorView
	Timestamps, Metadata                                           []kvView
	Usage                                                          *openai.BatchUsage
}
type batchErrorPageData struct {
	Title, Nonce, ErrorHeading, ErrorType, Message string
	StatusCode                                     int
	ShowRetry, IsUnavailable                       bool
}

func newBatchHTMLRenderer() *batchHTMLRenderer {
	r := &batchHTMLRenderer{}
	for _, s := range []struct {
		name string
		dst  **template.Template
	}{
		{name: "templates/list.html", dst: &r.listTmpl},
		{name: "templates/detail.html", dst: &r.detailTmpl},
		{name: "templates/error.html", dst: &r.errorTmpl},
	} {
		tmpl, err := template.ParseFS(batchHTMLTemplatesFS, "templates/layout.html", s.name)
		if err != nil {
			r.parseErr = fmt.Errorf("parse %s: %w", s.name, err)
			return r
		}
		*s.dst = tmpl
	}
	return r
}

func (h *batchHTMLRenderer) renderList(w http.ResponseWriter, r *http.Request, resp openai.ListBatchResponse, p batchListViewParams) {
	if h == nil {
		writeFailClosedHTML(w, r)
		return
	}
	rows := make([]batchRowView, 0, len(resp.Data))
	for _, b := range resp.Data {
		outID, outURL := resolveFileLink(b.OutputFileID)
		errID, errURL := resolveFileLink(b.ErrorFileID)
		rows = append(rows, batchRowView{
			ID: b.ID, DetailURL: batchDetailURL(b.ID), Status: string(b.Status), StatusClass: statusBadgeClass(b.Status),
			Endpoint: string(b.Endpoint), Model: b.Model, CreatedAt: formatUnixUTC(b.CreatedAt),
			Completed: b.RequestCounts.Completed, Failed: b.RequestCounts.Failed, Total: b.RequestCounts.Total, Processed: clampedProcessed(b.RequestCounts),
			OutputFileID: outID, OutputDownloadURL: outURL, ErrorFileID: errID, ErrorDownloadURL: errURL,
		})
	}
	var firstURL, nextURL string
	if p.After != "" {
		firstURL = batchListPageURL(p.Limit, p.LimitSet, "")
	}
	if resp.HasMore && resp.LastID != nil && *resp.LastID != "" {
		nextURL = batchListPageURL(p.Limit, p.LimitSet, *resp.LastID)
	}
	data := batchListPageData{
		Title: "Batches", Batches: rows, Limit: p.Limit, After: p.After,
		SelfURL: batchListPageURL(p.Limit, p.LimitSet, p.After), FirstURL: firstURL, NextURL: nextURL,
	}
	h.renderHTML(w, r, http.StatusOK, h.listTmpl, func(n string) { data.Nonce = n }, &data, false)
}

func (h *batchHTMLRenderer) renderDetail(w http.ResponseWriter, r *http.Request, b *openai.Batch) {
	if h == nil {
		writeFailClosedHTML(w, r)
		return
	}
	outID, outURL := resolveFileLink(b.OutputFileID)
	errID, errURL := resolveFileLink(b.ErrorFileID)
	var jobErrors []batchErrorView
	if b.Errors != nil && len(b.Errors.Data) > 0 {
		jobErrors = make([]batchErrorView, 0, len(b.Errors.Data))
		for _, e := range b.Errors.Data {
			ev := batchErrorView{Code: e.Code, Message: e.Message}
			if e.Param != nil {
				ev.Param = *e.Param
			}
			if e.Line != nil {
				ev.HasLine, ev.Line = true, *e.Line
			}
			jobErrors = append(jobErrors, ev)
		}
	}
	isTerminal := b.Status.IsTerminal()
	data := batchDetailPageData{
		Title: "Batch " + b.ID, ID: b.ID, PollURL: batchDetailURL(b.ID), Status: string(b.Status), StatusClass: statusBadgeClass(b.Status),
		IsTerminal: isTerminal, RenderedAtUTC: time.Now().UTC().Format(time.RFC3339),
		Endpoint: string(b.Endpoint), Model: b.Model, InputFileID: b.InputFileID, CompletionWindow: b.CompletionWindow,
		Completed: b.RequestCounts.Completed, Failed: b.RequestCounts.Failed, Total: b.RequestCounts.Total,
		Remaining: max(b.RequestCounts.Total-b.RequestCounts.Completed-b.RequestCounts.Failed, 0), Processed: clampedProcessed(b.RequestCounts),
		OutputFileID: outID, OutputDownloadURL: outURL, ErrorFileID: errID, ErrorDownloadURL: errURL,
		JobErrors: jobErrors, Timestamps: buildTimestamps(b), Metadata: buildSortedMetadata(b.Metadata), Usage: b.Usage,
	}
	h.renderHTML(w, r, http.StatusOK, h.detailTmpl, func(n string) { data.Nonce = n }, &data, !isTerminal)
}

func (h *batchHTMLRenderer) renderError(w http.ResponseWriter, r *http.Request, apiErr openai.APIError) {
	if h == nil {
		writeFailClosedHTML(w, r)
		return
	}
	status := apiErr.HTTPStatus
	if status == 0 {
		status = http.StatusInternalServerError
	}
	heading := http.StatusText(status)
	if status == http.StatusNotFound {
		heading = "Batch Not Found"
	}
	isUnavail := status == http.StatusBadGateway || status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
	data := batchErrorPageData{
		Title: heading, StatusCode: status, ErrorHeading: heading, ErrorType: apiErr.Type,
		Message: apiErr.Message, ShowRetry: isUnavail || status == http.StatusInternalServerError, IsUnavailable: isUnavail,
	}
	h.renderHTML(w, r, status, h.errorTmpl, func(n string) { data.Nonce = n }, &data, false)
}

func (h *batchHTMLRenderer) renderHTML(w http.ResponseWriter, r *http.Request, status int, tmpl *template.Template, setNonce func(string), data any, allowScript bool) {
	if h == nil || h.parseErr != nil || tmpl == nil {
		if h != nil && h.parseErr != nil {
			logging.FromRequest(r).Error(h.parseErr, "HTML renderer unavailable")
		}
		writeFailClosedHTML(w, r)
		return
	}
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		logging.FromRequest(r).Error(err, "failed to generate CSP nonce")
		writeFailClosedHTML(w, r)
		return
	}
	nonce := base64.RawStdEncoding.EncodeToString(raw[:])
	setNonce(nonce)
	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, "layout", data); err != nil {
		logging.FromRequest(r).Error(err, "failed to render HTML template")
		writeFailClosedHTML(w, r)
		return
	}
	csp := fmt.Sprintf(htmlCSPStatic, nonce)
	if allowScript {
		csp = fmt.Sprintf(htmlCSPPoll, nonce, nonce)
	}
	setBaseHTMLHeaders(w.Header(), "text/html; charset=utf-8", buf.Len())
	w.Header().Set("Content-Security-Policy", csp)
	w.WriteHeader(status)
	if r.Method != http.MethodHead {
		if _, err := w.Write(buf.Bytes()); err != nil {
			logging.FromRequest(r).Error(err, "failed to write HTML response", "status", status, "dataLen", buf.Len())
		}
	}
}

func setBaseHTMLHeaders(hdr http.Header, contentType string, length int) {
	hdr.Set("Content-Type", contentType)
	addVaryAccept(hdr)
	hdr.Set("Cache-Control", "no-store")
	hdr.Set("Referrer-Policy", "no-referrer")
	if hdr.Get("X-Content-Type-Options") == "" {
		hdr.Set("X-Content-Type-Options", "nosniff")
	}
	if hdr.Get("X-Frame-Options") == "" {
		hdr.Set("X-Frame-Options", "DENY")
	}
	hdr.Set("Content-Length", strconv.Itoa(length))
}

func writeFailClosedHTML(w http.ResponseWriter, r *http.Request) {
	const body = "Internal Server Error\n"
	setBaseHTMLHeaders(w.Header(), "text/plain; charset=utf-8", len(body))
	w.WriteHeader(http.StatusInternalServerError)
	if r.Method != http.MethodHead {
		_, _ = w.Write([]byte(body))
	}
}

func resolveFileLink(id *string) (string, string) {
	if id == nil || *id == "" {
		return "", ""
	}
	return *id, "/v1/files/" + url.PathEscape(*id) + "/content"
}
func batchDetailURL(id string) string { return "/v1/batches/" + url.PathEscape(id) }
func formatUnixUTC(ts int64) string   { return time.Unix(ts, 0).UTC().Format(time.RFC3339) }

func batchListPageURL(limit int, limitSet bool, after string) string {
	v := url.Values{}
	if limitSet && limit > 0 {
		v.Set(common.QueryParamLimit, strconv.Itoa(limit))
	}
	if after != "" {
		v.Set(common.QueryParamAfter, after)
	}
	if len(v) == 0 {
		return "/v1/batches"
	}
	return "/v1/batches?" + v.Encode()
}

func clampedProcessed(c openai.BatchRequestCounts) int64 {
	p := max(c.Completed+c.Failed, 0)
	if c.Total > 0 && p > c.Total {
		return c.Total
	}
	return p
}

func statusBadgeClass(status openai.BatchStatus) string {
	switch status {
	case openai.BatchStatusValidating, openai.BatchStatusInProgress, openai.BatchStatusFinalizing, openai.BatchStatusCancelling:
		return "badge-running"
	case openai.BatchStatusCompleted:
		return "badge-completed"
	case openai.BatchStatusFailed:
		return "badge-failed"
	case openai.BatchStatusExpired:
		return "badge-expired"
	case openai.BatchStatusCancelled:
		return "badge-cancelled"
	default:
		return "badge-neutral"
	}
}

func buildTimestamps(b *openai.Batch) []kvView {
	out := []kvView{{Key: "Created", Value: formatUnixUTC(b.CreatedAt)}}
	for _, e := range []struct {
		label string
		ts    *int64
	}{
		{label: "In progress", ts: b.InProgressAt}, {label: "Finalizing", ts: b.FinalizingAt},
		{label: "Completed", ts: b.CompletedAt}, {label: "Failed", ts: b.FailedAt},
		{label: "Cancelling", ts: b.CancellingAt}, {label: "Cancelled", ts: b.CancelledAt},
		{label: "Expired", ts: b.ExpiredAt}, {label: "Expires", ts: b.ExpiresAt},
	} {
		if e.ts != nil {
			out = append(out, kvView{Key: e.label, Value: formatUnixUTC(*e.ts)})
		}
	}
	return out
}

func buildSortedMetadata(m map[string]string) []kvView {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	out := make([]kvView, 0, len(keys))
	for _, k := range keys {
		out = append(out, kvView{Key: k, Value: m[k]})
	}
	return out
}
