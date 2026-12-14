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

// TestRustToGoRollbackBoundary characterizes an UNSUPPORTED downgrade. Passing
// means the isolation/invisibility described in the rollback guide was reproduced,
// not that Go can serve Rust state. It never touches the supplied database's tables:
// TEST_POSTGRES_URL is only used to create and drop fresh test databases.
func TestRustToGoRollbackBoundary(t *testing.T) {
	rustBin, adminURL := os.Getenv("BATCH_GATEWAY_RUST_BIN"), os.Getenv("TEST_POSTGRES_URL")
	if rustBin == "" || adminURL == "" {
		t.Skip("requires BATCH_GATEWAY_RUST_BIN and TEST_POSTGRES_URL (with CREATE DATABASE)")
	}
	for _, mode := range []string{"native", "go"} {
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
				"compat": mode, "roles": []string{"api"},
				"api":           map[string]any{"listen": "127.0.0.1:" + port, "shutdown_delay": 0, "shutdown_timeout": 2},
				"observability": map[string]any{"listen": "127.0.0.1:" + freePort(t)},
				"postgres":      map[string]any{"url": dbURL, "ssl_mode": "disable"},
				"store":         map[string]any{"filesystem": map[string]any{"root": store}},
				"sealing":       map[string]any{"enabled": false},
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
			stopRust := startRust()
			rustFile := upload(base)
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
			goConfig := &common.ServerConfig{
				Host: "127.0.0.1", Port: "0", ProxyToken: "rollback-test",
				InputHeaders:  map[string]string{"tenant": "X-MaaS-Username", "proxy_token": "X-Gateway-Token"},
				DBClientCfg:   sharedcfg.DBClientConfig{Type: "postgresql", PostgreSQLCfg: postgresql.PostgreSQLConfig{Url: dbURL}},
				FileClientCfg: sharedcfg.FileClientConfig{Type: "fs", FSConfig: fsclient.Config{BasePath: store}},
				FileAPI:       common.FileAPIConfig{DefaultExpirationSeconds: 86400, MaxSizeBytes: 1048576, MaxLineCount: 100},
				BatchAPI:      common.BatchAPIConfig{BatchEventTTLSeconds: 3600},
			}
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
			goFile := upload(goHTTP.URL)
			goBatch := batch(goHTTP.URL, goFile)
			jobs, err = queue.PQDequeue(ctx, time.Minute, 100)
			if err != nil {
				t.Fatal(err)
			}
			if len(jobs) != 1 || jobs[0].ID != goBatch {
				t.Fatal("Go control batch was not claimable")
			}
			if got := request(goHTTP.URL, "GET", "/v1/files/"+goFile+"/content", "", nil, 200); !bytes.Equal(got, input) {
				t.Fatal("Go file mismatch")
			}
			goHTTP.Close()
			if err := gateway.clients.Close(); err != nil {
				t.Fatal(err)
			}
			stopRust = startRust()
			defer stopRust()
			if got := request(base, "GET", "/v1/files/"+rustFile+"/content", "", nil, 200); !bytes.Equal(got, input) {
				t.Fatal("Rust file was damaged by Go")
			}
			for _, state := range states {
				request(base, "GET", "/v1/batches/"+ids[state], "", nil, 200)
			}
			request(base, "GET", "/v1/files/"+goFile, "", nil, 404)
			request(base, "GET", "/v1/batches/"+goBatch, "", nil, 404)
			t.Log("Rust data survived Go startup/writes; Go-created data is invisible after returning to Rust")
		})
	}
}
