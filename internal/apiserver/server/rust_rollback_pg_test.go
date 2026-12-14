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

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/common"
	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql"
	fsclient "github.com/llm-d/llm-d-batch-gateway/internal/files_store/fs"
	sharedcfg "github.com/llm-d/llm-d-batch-gateway/internal/shared/config"
)

// TestGoRustStateMigration reproduces the unconverted boundary, then proves a
// drained Rust -> Go -> Rust -> Go round trip over real PostgreSQL and file bytes.
// The supplied database is used only to create/drop isolated test databases.
func TestGoRustStateMigration(t *testing.T) {
	rustBin, adminURL := os.Getenv("BATCH_GATEWAY_RUST_BIN"), os.Getenv("TEST_POSTGRES_URL")
	if rustBin == "" || adminURL == "" {
		t.Skip("requires BATCH_GATEWAY_RUST_BIN and TEST_POSTGRES_URL (with CREATE DATABASE)")
	}
	for _, mode := range []string{"native", "go", "go-first"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			admin, err := pgx.Connect(ctx, adminURL)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = admin.Close(context.Background()) }()
			name := "rollback_" + strings.ReplaceAll(uuid.NewString(), "-", "")
			quoted := pgx.Identifier{name}.Sanitize()
			if _, err := admin.Exec(ctx, "CREATE DATABASE "+quoted); err != nil {
				t.Fatal(err)
			}
			defer func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if _, err := admin.Exec(cleanup, "DROP DATABASE "+quoted+" WITH (FORCE)"); err != nil {
					t.Error(err)
				}
			}()
			cfg, err := pgxpool.ParseConfig(adminURL)
			if err != nil {
				t.Fatal(err)
			}
			cfg.ConnConfig.Database = name
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer pool.Close()
			// ConnString preserves the original text rather than Database edits.
			parsed, err := url.Parse(adminURL)
			if err != nil || parsed.Scheme != "postgres" && parsed.Scheme != "postgresql" {
				t.Fatal("TEST_POSTGRES_URL must be a PostgreSQL URL")
			}
			parsed.Path = "/" + name
			parsed.RawPath = ""
			query := parsed.Query()
			query.Del("dbname")
			query.Del("database")
			parsed.RawQuery = query.Encode()
			dbURL := parsed.String()
			target, err := pgx.ParseConfig(dbURL)
			if err != nil || target.Database != name {
				t.Fatal("test URL must select only the freshly created database")
			}
			dir := t.TempDir()
			store := filepath.Join(dir, "store")
			port := freePort(t)
			configPath := filepath.Join(dir, "rust.json")
			config := map[string]any{
				"compat": "native", "roles": []string{"api"},
				"api":           map[string]any{"listen": "127.0.0.1:" + port, "shutdown_delay": 0, "shutdown_timeout": 2},
				"observability": map[string]any{"listen": "127.0.0.1:" + freePort(t)},
				"postgres":      map[string]any{"url": dbURL, "ssl_mode": "disable"},
				"store":         map[string]any{"filesystem": map[string]any{"root": store}},
				"sealing":       map[string]any{"enabled": false},
			}
			if mode == "go" {
				config["compat"] = "go"
			}
			data, err := json.Marshal(config)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(configPath, data, 0600); err != nil {
				t.Fatal(err)
			}
			command := func(args ...string) *exec.Cmd {
				cmd := exec.CommandContext(ctx, rustBin, args...)
				// Do not inherit user storage, identity or database overrides.
				for _, entry := range os.Environ() {
					if !strings.HasPrefix(entry, "BATCH_GATEWAY_") {
						cmd.Env = append(cmd.Env, entry)
					}
				}
				cmd.Env = append(cmd.Env, "BATCH_GATEWAY_PROXY_TOKEN=rollback-test")
				return cmd
			}
			if output, err := command("--config", configPath, "migrate").CombinedOutput(); err != nil {
				t.Fatalf("migrate: %v\n%s", err, output)
			}
			base := "http://127.0.0.1:" + port
			client := &http.Client{Timeout: 5 * time.Second}
			startRust := func() func() {
				t.Helper()
				log, err := os.Create(filepath.Join(dir, "rust.log"))
				if err != nil {
					t.Fatal(err)
				}
				cmd := command("--config", configPath)
				cmd.Stdout, cmd.Stderr = log, log
				if err := cmd.Start(); err != nil {
					_ = log.Close()
					t.Fatal(err)
				}
				done := make(chan error, 1)
				go func() { done <- cmd.Wait() }()
				stopped := false
				stop := func() {
					if stopped {
						return
					}
					stopped = true
					_ = cmd.Process.Signal(os.Interrupt)
					select {
					case <-done:
					case <-time.After(5 * time.Second):
						_ = cmd.Process.Kill()
						<-done
					}
					_ = log.Close()
				}
				t.Cleanup(stop)
				for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); {
					req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/files", nil)
					if err != nil {
						t.Fatal(err)
					}
					req.Header.Set("X-MaaS-Username", "rollback-tenant")
					req.Header.Set("X-Gateway-Token", "rollback-test")
					resp, err := client.Do(req)
					if err == nil {
						_ = resp.Body.Close()
						if resp.StatusCode == http.StatusOK {
							return stop
						}
					}
					time.Sleep(25 * time.Millisecond)
				}
				stop()
				output, _ := os.ReadFile(filepath.Join(dir, "rust.log"))
				t.Fatalf("Rust did not become ready: %s", output)
				return stop
			}
			request := func(base, method, path, contentType string, body []byte, status int) []byte {
				t.Helper()
				req, err := http.NewRequestWithContext(ctx, method, base+path, bytes.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("X-MaaS-Username", "rollback-tenant")
				req.Header.Set("X-Gateway-Token", "rollback-test")
				if contentType != "" {
					req.Header.Set("Content-Type", contentType)
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				result, err := io.ReadAll(resp.Body)
				if err != nil {
					t.Fatal(err)
				}
				if resp.StatusCode != status {
					t.Fatalf("%s %s: got %d, want %d: %s", method, path, resp.StatusCode, status, result)
				}
				return result
			}
			objectID := func(data []byte) string {
				t.Helper()
				var object struct {
					ID string `json:"id"`
				}
				if err := json.Unmarshal(data, &object); err != nil {
					t.Fatal(err)
				}
				if object.ID == "" {
					t.Fatalf("missing id: %s", data)
				}
				return object.ID
			}
			input := []byte("{\"custom_id\":\"one\",\"method\":\"POST\",\"url\":\"/v1/chat/completions\",\"body\":{\"model\":\"test\",\"messages\":[{\"role\":\"user\",\"content\":\"hello\"}]}}\n")
			upload := func(base string) string {
				t.Helper()
				var body bytes.Buffer
				writer := multipart.NewWriter(&body)
				if err := writer.WriteField("purpose", "batch"); err != nil {
					t.Fatal(err)
				}
				part, err := writer.CreateFormFile("file", "input.jsonl")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := part.Write(input); err != nil {
					t.Fatal(err)
				}
				if err := writer.Close(); err != nil {
					t.Fatal(err)
				}
				return objectID(request(base, "POST", "/v1/files", writer.FormDataContentType(), body.Bytes(), 200))
			}
			batch := func(base, file string) string {
				t.Helper()
				body, err := json.Marshal(map[string]string{"input_file_id": file, "endpoint": "/v1/chat/completions", "completion_window": "24h"})
				if err != nil {
					t.Fatal(err)
				}
				return objectID(request(base, "POST", "/v1/batches", "application/json", body, 200))
			}
			handoff := func(wantError string, args ...string) []byte {
				t.Helper()
				output, err := command(append([]string{"--config", configPath, "transfer"}, args...)...).CombinedOutput()
				if wantError != "" {
					if err == nil || !strings.Contains(string(output), wantError) {
						t.Fatalf("handoff: expected %q failure, got %v: %s", wantError, err, output)
					}
				} else if err != nil {
					t.Fatalf("handoff: %v: %s", err, output)
				}
				return output
			}
			execute := func(query string, args ...any) {
				t.Helper()
				conn, err := pgx.Connect(ctx, dbURL)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = conn.Close(ctx) }()
				if _, err := conn.Exec(ctx, query, args...); err != nil {
					t.Fatal(err)
				}
			}
			count := func(query string) int64 {
				t.Helper()
				conn, err := pgx.Connect(ctx, dbURL)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = conn.Close(ctx) }()
				var n int64
				if err := conn.QueryRow(ctx, query).Scan(&n); err != nil {
					t.Fatal(err)
				}
				return n
			}
			goConfig := &common.ServerConfig{
				Host: "127.0.0.1", Port: "0", ProxyToken: "rollback-test",
				InputHeaders:  map[string]string{"tenant": "X-MaaS-Username", "proxy_token": "X-Gateway-Token"},
				DBClientCfg:   sharedcfg.DBClientConfig{Type: "postgresql", PostgreSQLCfg: postgresql.PostgreSQLConfig{Url: dbURL}},
				FileClientCfg: sharedcfg.FileClientConfig{Type: "fs", FSConfig: fsclient.Config{BasePath: store}},
				FileAPI:       common.FileAPIConfig{DefaultExpirationSeconds: 86400, MaxSizeBytes: 1048576, MaxLineCount: 100},
				BatchAPI:      common.BatchAPIConfig{BatchEventTTLSeconds: 3600},
			}

			if mode == "go-first" {
				gateway, err := New(ctx, goConfig)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = gateway.clients.Close() }()
				goHTTP := httptest.NewServer(gateway.apiHandler)
				defer goHTTP.Close()
				file := upload(goHTTP.URL)
				id := batch(goHTTP.URL, file)
				execute(`UPDATE batch_items SET expiry=extract(epoch from now())::bigint+86400,spec=jsonb_set(spec,'{completion_window}','"1h30m"'),tags='{"pth:x-private":"retained"}',status=jsonb_build_object('status','failed','failed_at',extract(epoch from now())::bigint,'model','retained-model','request_counts',jsonb_build_object('total',0,'completed',0,'failed',0)) WHERE id=$1`, id)
				goHTTP.Close()
				if err := gateway.clients.Close(); err != nil {
					t.Fatal(err)
				}
				pool.Close()
				handoff("", "--to", "rust")
				handoff("", "--to", "rust", "--apply")
				stop := startRust()
				if got := request(base, "GET", "/v1/files/"+file+"/content", "", nil, 200); !bytes.Equal(got, input) {
					t.Fatal("Go-first bytes differ")
				}
				request(base, "GET", "/v1/batches/"+id, "", nil, 200)
				request(base, "GET", "/v1/files?after="+file, "", nil, 200)
				rustNew := batch(base, file)
				stop()
				execute("UPDATE batch_gateway_batches SET status='failed',failed_at=created_at WHERE id=$1", rustNew)
				handoff("", "--to", "go", "--apply")
				gateway, err = New(ctx, goConfig)
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = gateway.clients.Close() }()
				goHTTP = httptest.NewServer(gateway.apiHandler)
				defer goHTTP.Close()
				request(goHTTP.URL, "GET", "/v1/batches/"+rustNew, "", nil, 200)
				original := request(goHTTP.URL, "GET", "/v1/batches/"+id, "", nil, 200)
				if !bytes.Contains(original, []byte("retained-model")) {
					t.Fatal("Go-only model field lost")
				}
				if count("SELECT count(*) FROM batch_items WHERE expiry > extract(epoch from now()) AND status->>'expires_at' IS NULL AND spec->>'completion_window'='1h30m'") != 1 {
					t.Fatal("Go retention/deadline/window lost")
				}
				if count("SELECT count(*) FROM batch_items WHERE tags->>'pth:x-private'='retained'") != 1 {
					t.Fatal("Go-only headers lost")
				}
				t.Log("Verified initial Go -> Rust -> Go migration with fresh Rust catalogs and new Rust writes")
				return
			}
			stopRust := startRust()
			rustFile := upload(base)
			deletedFile := upload(base)
			outputFile := upload(base)
			errorFile := upload(base)
			states := []string{"validating", "in_progress", "finalizing", "cancelling", "completed", "failed", "expired", "cancelled"}
			ids := make(map[string]string)
			for _, state := range states {
				id := batch(base, rustFile)
				ids[state] = id
				// API-created rows with SQL lifecycle fixtures: this tests stored
				// state readability, not inference or cross-language recovery.
				if state != "validating" {
					_, err := pool.Exec(ctx, `UPDATE batch_gateway_batches SET status=$2,
                        in_progress_at=created_at, finalizing_at=created_at, cancelling_at=created_at,
                        completed_at=CASE WHEN $2='completed' THEN created_at END,
                        failed_at=CASE WHEN $2='failed' THEN created_at END,
                        expired_at=CASE WHEN $2='expired' THEN created_at END,
                        cancelled_at=CASE WHEN $2='cancelled' THEN created_at END WHERE id=$1`, id, state)
					if err != nil {
						t.Fatal(err)
					}
				}
				request(base, "GET", "/v1/batches/"+id, "", nil, 200)
			}
			if got := request(base, "GET", "/v1/files/"+rustFile+"/content", "", nil, 200); !bytes.Equal(got, input) {
				t.Fatal("Rust file mismatch")
			}
			stopRust()

			gateway, err := New(ctx, goConfig)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gateway.clients.Close() }()
			goHTTP := httptest.NewServer(gateway.apiHandler)
			defer goHTTP.Close()
			for _, path := range []string{"/v1/files/" + rustFile, "/v1/files/" + rustFile + "/content"} {
				request(goHTTP.URL, "GET", path, "", nil, 404)
			}
			for _, state := range states {
				request(goHTTP.URL, "GET", "/v1/batches/"+ids[state], "", nil, 404)
				t.Logf("UNSUPPORTED: Go GET Rust %s batch returned 404", state)
			}
			for _, path := range []string{"/v1/files", "/v1/batches"} {
				var list struct {
					Data []json.RawMessage `json:"data"`
				}
				if err := json.Unmarshal(request(goHTTP.URL, "GET", path, "", nil, 200), &list); err != nil {
					t.Fatal(err)
				}
				if len(list.Data) != 0 {
					t.Fatalf("expected invisible Rust rows at %s", path)
				}
			}
			queue, err := postgresql.NewPostgresBatchQueueClient(ctx, &goConfig.DBClientCfg.PostgreSQLCfg, "rollback-go")
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = queue.Close() }()
			jobs, err := queue.PQDequeue(ctx, time.Minute, 100)
			if err != nil {
				t.Fatal(err)
			}
			if len(jobs) != 0 {
				t.Fatalf("Go unexpectedly claimed Rust work: %v", jobs)
			}
			t.Log("UNSUPPORTED: Go lists are empty and Go queue claims zero Rust batches")

			handoff("connections remain", "--to", "go")
			goHTTP.Close()
			if err := gateway.clients.Close(); err != nil {
				t.Fatal(err)
			}
			if err := queue.Close(); err != nil {
				t.Fatal(err)
			}
			pool.Close()
			handoff("drain all batches", "--to", "go", "--apply")
			execute("UPDATE batch_gateway_batches SET status='cancelled', cancelling_at=created_at, cancelled_at=created_at WHERE status NOT IN ('completed','failed','expired','cancelled')")
			execute("INSERT INTO file_items(id,tenant_id,expiry) VALUES('occupied','tenant',0)")
			handoff("not empty and has no handoff baseline", "--to", "go", "--apply")
			execute("DELETE FROM file_items WHERE id='occupied'")
			execute(`UPDATE batch_gateway_batches SET metadata='{"origin":"rust"}', total_requests=1, completed_requests=1,
                owner_issuer='audit-issuer', owner_subject='alice', usage='{"input_tokens":10,"output_tokens":5,"total_tokens":15,"input_tokens_details":{"cached_tokens":2},"output_tokens_details":{"reasoning_tokens":1}}' WHERE id=$1`, ids["completed"])
			execute("UPDATE batch_gateway_files SET purpose='batch_output' WHERE id=$1 OR id=$2", outputFile, errorFile)
			execute("UPDATE batch_gateway_files SET expires_at=NULL WHERE id=$1", deletedFile)
			execute(`UPDATE batch_gateway_batches SET output_file_id=$2,error_file_id=$3,errors='[{"code":"test_error","message":"retained error","param":"body","line":2}]' WHERE id=$1`, ids["completed"], outputFile, errorFile)
			// A noncanonical Rust key must be copied; missing or conflicting bytes
			// must never publish metadata or overwrite an existing destination.
			fileConn, err := pgx.Connect(ctx, dbURL)
			if err != nil {
				t.Fatal(err)
			}
			var originalKey string
			if err := fileConn.QueryRow(ctx, "SELECT storage_key FROM batch_gateway_files WHERE id=$1", rustFile).Scan(&originalKey); err != nil {
				t.Fatal(err)
			}
			_ = fileConn.Close(ctx)
			canonicalPath := filepath.Join(store, originalKey)
			movedKey := "handoff/original.jsonl"
			movedPath := filepath.Join(store, movedKey)
			if err := os.MkdirAll(filepath.Dir(movedPath), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(canonicalPath, movedPath); err != nil {
				t.Fatal(err)
			}
			execute("UPDATE batch_gateway_files SET storage_key=$2 WHERE id=$1", rustFile, movedKey)
			if err := os.Rename(movedPath, movedPath+".missing"); err != nil {
				t.Fatal(err)
			}
			handoff("file object is missing", "--to", "go", "--apply")
			if err := os.Rename(movedPath+".missing", movedPath); err != nil {
				t.Fatal(err)
			}
			conflict := bytes.Repeat([]byte("x"), len(input))
			if err := os.WriteFile(canonicalPath, conflict, 0600); err != nil {
				t.Fatal(err)
			}
			handoff("destination object differs", "--to", "go", "--apply")
			if got, err := os.ReadFile(canonicalPath); err != nil || !bytes.Equal(got, conflict) {
				t.Fatal("conflicting object overwritten")
			}
			if err := os.Remove(canonicalPath); err != nil {
				t.Fatal(err)
			}
			execute("UPDATE batch_gateway_batches SET last_progress_at=created_at+123,pass_through_headers=decode('abcd','hex') WHERE id=$1", ids["completed"])
			execute("INSERT INTO batch_gateway_batches_quota(batch_id,tenant_id,reserved_tokens,charged_tokens,settled_at) SELECT id,tenant_id,100,15,completed_at FROM batch_gateway_batches WHERE id=$1", ids["completed"])
			handoff("--disable-batch-quota", "--to", "go", "--apply")
			handoff("", "--to", "go", "--disable-batch-quota")
			if count("SELECT count(*) FROM batch_items") != 0 {
				t.Fatal("dry run published metadata")
			}
			if _, err := os.Stat(canonicalPath); !os.IsNotExist(err) {
				t.Fatal("dry run copied bytes")
			}
			// A destination failure rolls back every catalog write. Retry is safe.
			execute(`CREATE FUNCTION reject_handoff() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected handoff failure'; END; $$;
                CREATE TRIGGER reject_handoff BEFORE INSERT ON batch_items FOR EACH STATEMENT EXECUTE FUNCTION reject_handoff()`)
			handoff("injected handoff failure", "--to", "go", "--apply", "--disable-batch-quota")
			if count("SELECT count(*) FROM file_items") != 0 {
				t.Fatal("failed handoff published files")
			}
			for _, path := range []string{canonicalPath, movedPath} {
				if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, input) {
					t.Fatal("retryable copy or original missing")
				}
			}
			execute("DROP TRIGGER reject_handoff ON batch_items; DROP FUNCTION reject_handoff()")
			handoff("", "--to", "go", "--apply", "--disable-batch-quota")
			repeated := handoff("", "--to", "go", "--apply", "--disable-batch-quota")
			if !strings.Contains(string(repeated), `"already_active": true`) {
				t.Fatalf("retry not idempotent: %s", repeated)
			}
			conn, err := pgx.Connect(ctx, dbURL)
			if err != nil {
				t.Fatal(err)
			}
			_, err = conn.Exec(ctx, "UPDATE batch_gateway_files SET filename='stale-writer'")
			_ = conn.Close(ctx)
			if err == nil {
				t.Fatal("inactive Rust writer was not fenced")
			}
			startupCtx, stopStartup := context.WithTimeout(ctx, 5*time.Second)
			startup := exec.CommandContext(startupCtx, rustBin, "--config", configPath)
			startup.Env = command().Env
			startupOutput, startupErr := startup.CombinedOutput()
			stopStartup()
			if startupErr == nil || !bytes.Contains(startupOutput, []byte("inactive after handoff to Go")) {
				t.Fatalf("inactive Rust startup: %v: %s", startupErr, startupOutput)
			}
			gateway, err = New(ctx, goConfig)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gateway.clients.Close() }()
			goHTTP = httptest.NewServer(gateway.apiHandler)
			defer goHTTP.Close()
			for _, state := range states {
				request(goHTTP.URL, "GET", "/v1/batches/"+ids[state], "", nil, 200)
			}
			if got := request(goHTTP.URL, "GET", "/v1/files/"+rustFile+"/content", "", nil, 200); !bytes.Equal(got, input) {
				t.Fatal("migrated Rust bytes differ")
			}
			verifyOutputs := func(baseURL string) {
				t.Helper()
				var detail struct {
					Output string `json:"output_file_id"`
					Error  string `json:"error_file_id"`
					Errors struct {
						Data []struct {
							Code string `json:"code"`
							Line int    `json:"line"`
						} `json:"data"`
					} `json:"errors"`
				}
				if err := json.Unmarshal(request(baseURL, "GET", "/v1/batches/"+ids["completed"], "", nil, 200), &detail); err != nil {
					t.Fatal(err)
				}
				if detail.Output != outputFile || detail.Error != errorFile || len(detail.Errors.Data) != 1 || detail.Errors.Data[0].Code != "test_error" || detail.Errors.Data[0].Line != 2 {
					t.Fatalf("output/error references lost: %+v", detail)
				}
				for _, id := range []string{outputFile, errorFile} {
					if got := request(baseURL, "GET", "/v1/files/"+id+"/content", "", nil, 200); !bytes.Equal(got, input) {
						t.Fatal("output bytes differ")
					}
				}
			}
			verifyOutputs(goHTTP.URL)
			request(goHTTP.URL, "GET", "/v1/files/"+deletedFile, "", nil, 200)
			if count("SELECT count(*) FROM batch_items WHERE expiry <> 0") != 0 {
				t.Fatal("execution deadline became GC retention")
			}
			request(goHTTP.URL, "GET", "/v1/files?after="+rustFile, "", nil, 200)
			detail := request(goHTTP.URL, "GET", "/v1/batches/"+ids["completed"], "", nil, 200)
			var completed struct {
				Usage struct {
					Total int64 `json:"total_tokens"`
				} `json:"usage"`
				Metadata map[string]string `json:"metadata"`
			}
			if err := json.Unmarshal(detail, &completed); err != nil {
				t.Fatal(err)
			}
			if completed.Usage.Total != 15 || completed.Metadata["origin"] != "rust" {
				t.Fatalf("lost terminal fields: %s", detail)
			}
			req, err := http.NewRequestWithContext(ctx, "GET", goHTTP.URL+"/v1/files/"+rustFile, nil)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("X-MaaS-Username", "other-tenant")
			req.Header.Set("X-Gateway-Token", "rollback-test")
			resp, err := client.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != 404 {
				t.Fatal("tenant isolation lost")
			}
			request(goHTTP.URL, "DELETE", "/v1/files/"+deletedFile, "", nil, 200)
			goFile := upload(goHTTP.URL)
			goBatch := batch(goHTTP.URL, rustFile)
			goUnknown := batch(goHTTP.URL, goFile)
			goRemoved := batch(goHTTP.URL, goFile)
			queue, err = postgresql.NewPostgresBatchQueueClient(ctx, &goConfig.DBClientCfg.PostgreSQLCfg, "migrated-go")
			if err != nil {
				t.Fatal(err)
			}
			jobs, err = queue.PQDequeue(ctx, time.Minute, 100)
			if err != nil || len(jobs) != 3 {
				t.Fatalf("new Go work not claimable: %v %v", jobs, err)
			}
			if err := queue.Close(); err != nil {
				t.Fatal(err)
			}
			for _, item := range []struct {
				id     string
				tokens int64
			}{{goBatch, 20}, {goUnknown, -1}, {goRemoved, 7}} {
				var usage any
				if item.tokens >= 0 {
					usage = map[string]any{"input_tokens": item.tokens, "output_tokens": 0, "total_tokens": item.tokens, "input_tokens_details": map[string]int64{"cached_tokens": 0}, "output_tokens_details": map[string]int64{"reasoning_tokens": 0}}
				}
				status, err := json.Marshal(map[string]any{"status": "completed", "completed_at": time.Now().Unix(), "in_progress_at": time.Now().Unix(), "request_counts": map[string]int{"total": 1, "completed": 1, "failed": 0}, "usage": usage})
				if err != nil {
					t.Fatal(err)
				}
				execute("UPDATE batch_items SET status=$2, processor_id=NULL WHERE id=$1", item.id, string(status))
			}
			// Go GC can remove terminal metadata; its usage still must be charged.
			execute("DELETE FROM batch_items WHERE id=$1", goRemoved)
			goHTTP.Close()
			if err := gateway.clients.Close(); err != nil {
				t.Fatal(err)
			}
			// An administrator bypassing the fence must not cause a silent merge.
			execute("BEGIN; SET LOCAL batch_gateway.handoff='on'; UPDATE batch_gateway_files SET filename='diverged'; COMMIT")
			handoff("changed since the last handoff", "--to", "rust", "--apply", "--unknown-usage-tokens", "100")
			execute("BEGIN; SET LOCAL batch_gateway.handoff='on'; UPDATE batch_gateway_files SET filename='input.jsonl'; COMMIT")
			handoff("--unknown-usage-tokens", "--to", "rust", "--apply")
			handoff("", "--to", "rust", "--apply", "--unknown-usage-tokens", "100")
			handoff("", "--to", "rust", "--apply", "--unknown-usage-tokens", "100")
			if count("SELECT sum(charged_tokens)::bigint FROM batch_gateway_batches_quota_history") != 142 {
				t.Fatal("quota charges were lost or repeated")
			}
			if count("SELECT count(*) FROM batch_gateway_batches WHERE owner_issuer='audit-issuer' AND owner_subject='alice' AND last_progress_at=created_at+123 AND pass_through_headers=decode('abcd','hex')") != 1 {
				t.Fatal("audit ownership lost")
			}
			inactiveGo, err := New(ctx, goConfig)
			if err == nil {
				_ = inactiveGo.clients.Close()
				t.Fatal("inactive Go startup succeeded")
			}
			if !strings.Contains(err.Error(), "catalog is inactive") {
				t.Fatalf("inactive Go startup: %v", err)
			}
			stopRust = startRust()
			verifyOutputs(base)
			for _, file := range []string{rustFile, goFile} {
				if got := request(base, "GET", "/v1/files/"+file+"/content", "", nil, 200); !bytes.Equal(got, input) {
					t.Fatal("round-trip bytes differ")
				}
			}
			request(base, "GET", "/v1/files/"+deletedFile, "", nil, 404)
			request(base, "GET", "/v1/files?after="+goFile, "", nil, 200)
			for _, id := range []string{ids["completed"], goBatch, goUnknown} {
				request(base, "GET", "/v1/batches/"+id, "", nil, 200)
			}
			request(base, "GET", "/v1/batches/"+goRemoved, "", nil, 404)
			newRust := batch(base, goFile)
			stopRust()
			execute("UPDATE batch_gateway_batches SET status='failed', failed_at=created_at WHERE id=$1", newRust)
			handoff("", "--to", "go", "--apply", "--disable-batch-quota")
			gateway, err = New(ctx, goConfig)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = gateway.clients.Close() }()
			goHTTP = httptest.NewServer(gateway.apiHandler)
			defer goHTTP.Close()
			for _, id := range []string{ids["completed"], goBatch, goUnknown, newRust} {
				request(goHTTP.URL, "GET", "/v1/batches/"+id, "", nil, 200)
			}
			request(goHTTP.URL, "GET", "/v1/files/"+deletedFile, "", nil, 404)
			t.Log("Verified Rust -> Go -> Rust -> Go: IDs, bytes, terminal fields, tenant isolation, deletion, new writes, quota history, fences, dry run and failed-publication retry")

		})
	}
}
