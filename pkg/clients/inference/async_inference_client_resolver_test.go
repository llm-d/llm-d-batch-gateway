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

package inference

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	asyncapi "github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/producer-sql/sqlqueue"
)

const testAsyncConsumerID = "processor-0"

func TestAsyncResolverRedisPayloadKeys(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "inline by default"
		if enabled {
			name = "payload references enabled"
		}
		t.Run(name, func(t *testing.T) {
			mr := miniredis.RunT(t)
			const requestQueue = "image-requests"
			r, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
				RedisURL:          "redis://" + mr.Addr(),
				RedisPayloadKeys:  enabled,
				ConsumerID:        testAsyncConsumerID,
				ResultPollTimeout: time.Second,
				Models: map[string]AsyncModelPoolConfig{
					"model-a": {PoolName: "pool-a", RequestQueueName: requestQueue, ResultQueueName: "image-results"},
				},
			}, testLogger(t))
			if err != nil {
				t.Fatalf("NewAsyncResolver: %v", err)
			}
			t.Cleanup(func() { _ = r.Close() })
			params := map[string]any{
				"model": "model-a",
				"messages": []any{map[string]any{
					"role": "user",
					"content": []any{map[string]any{
						"type":      "image_url",
						"image_url": map[string]any{"url": "data:image/png;base64," + strings.Repeat("A", 472*1024)},
					}},
				}},
			}
			if err := r.SharedClientFor("model-a").Submit(context.Background(), &GenerateRequest{
				RequestID: "image-1", Endpoint: "/v1/chat/completions", Params: params,
			}); err != nil {
				t.Fatalf("Submit: %s", err.Message)
			}
			members, err := mr.ZMembers(requestQueue)
			if err != nil || len(members) != 1 {
				t.Fatalf("queue has %d members, error %v; want one", len(members), err)
			}
			var request asyncapi.InternalRequest
			if err := json.Unmarshal([]byte(members[0]), &request); err != nil {
				t.Fatalf("decode envelope: %v", err)
			}
			if request.PublicRequest == nil {
				t.Fatal("missing public request")
			}
			if enabled {
				if request.PayloadRef == "" {
					t.Fatal("missing payload reference")
				}
				if len(members[0]) > 4096 {
					t.Fatalf("scheduling envelope has %d bytes; image should be stored separately", len(members[0]))
				}
				payload, err := mr.Get(request.PayloadRef)
				if err != nil {
					t.Fatalf("load referenced payload: %v", err)
				}
				if err := asyncapi.AttachPayload(&request, json.RawMessage(payload)); err != nil {
					t.Fatalf("attach payload: %v", err)
				}
			} else if request.PayloadRef != "" {
				t.Fatal("default producer must keep payloads inline for older dispatchers")
			}
			want, err := json.Marshal(params)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(request.PublicRequest.ReqPayload(), want) {
				t.Fatal("queued image payload changed")
			}
			if request.ResultQueueName != "image-results:"+testAsyncConsumerID {
				t.Fatalf("unexpected result route %q", request.ResultQueueName)
			}
		})
	}
}

func TestAsyncResolverRejectsRedisPayloadKeysForSQL(t *testing.T) {
	_, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
		Transport: AsyncTransportSQL, ConsumerID: testAsyncConsumerID, RedisPayloadKeys: true,
	}, testLogger(t))
	if err == nil || !strings.Contains(err.Error(), "redis payload keys require transport redis-sortedset") {
		t.Fatalf("expected transport mismatch error, got %v", err)
	}
}

func TestNormalizeAsyncTransport(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		want      string
		wantError bool
	}{
		{name: "empty defaults to Redis", input: "", want: AsyncTransportRedisSortedSet},
		{name: "Redis remains supported", input: AsyncTransportRedisSortedSet, want: AsyncTransportRedisSortedSet},
		{name: "SQL is supported", input: AsyncTransportSQL, want: AsyncTransportSQL},
		{name: "unknown transport is rejected", input: "unknown", wantError: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := NormalizeAsyncTransport(tt.input)
			if tt.wantError {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("NormalizeAsyncTransport: %v", err)
			}
			if got != tt.want {
				t.Fatalf("transport = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestNewAsyncResolver(t *testing.T) {
	t.Run("creates per-model clients", func(t *testing.T) {
		mr := miniredis.RunT(t)

		cfg := AsyncClientConfig{
			RedisURL:   "redis://" + mr.Addr(),
			ConsumerID: testAsyncConsumerID,
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "pool-a"},
				"model-b": {PoolName: "pool-b"},
			},
			ResultPollTimeout: time.Second,
		}

		r, err := NewAsyncResolver(context.Background(), cfg, testLogger(t))
		if err != nil {
			t.Fatalf("NewAsyncResolver: %v", err)
		}

		if got := r.SharedClientFor("model-a"); got == nil {
			t.Fatal("expected non-nil client for model-a")
		}
		if got := r.SharedClientFor("model-b"); got == nil {
			t.Fatal("expected non-nil client for model-b")
		}
		if !r.SupportsResultRecovery() {
			t.Fatal("Redis resolver should support result recovery")
		}
		if got := r.SharedClientFor("unknown"); got != nil {
			t.Fatalf("expected nil for unknown model, got %v", got)
		}
	})

	t.Run("returns nil for unknown model", func(t *testing.T) {
		mr := miniredis.RunT(t)

		r, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
			RedisURL:   "redis://" + mr.Addr(),
			ConsumerID: testAsyncConsumerID,
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "pool-a"},
			},
			ResultPollTimeout: time.Second,
		}, testLogger(t))
		if err != nil {
			t.Fatalf("NewAsyncResolver: %v", err)
		}

		if got := r.SharedClientFor("unknown"); got != nil {
			t.Fatalf("expected nil for unknown model, got %v", got)
		}
	})

	t.Run("rejects duplicate pool mapping", func(t *testing.T) {
		mr := miniredis.RunT(t)

		_, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
			RedisURL:   "redis://" + mr.Addr(),
			ConsumerID: testAsyncConsumerID,
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "shared-pool"},
				"model-b": {PoolName: "shared-pool"},
			},
			ResultPollTimeout: time.Second,
		}, testLogger(t))
		if err == nil {
			t.Fatal("expected error for duplicate pool mapping")
		}
	})

	t.Run("invalid Redis URL returns error", func(t *testing.T) {
		_, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
			RedisURL:   "not-a-url",
			ConsumerID: testAsyncConsumerID,
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "pool-a"},
			},
			ResultPollTimeout: time.Second,
		}, testLogger(t))
		if err == nil {
			t.Fatal("expected error for invalid Redis URL")
		}
	})

	t.Run("rejects empty consumer ID", func(t *testing.T) {
		mr := miniredis.RunT(t)
		_, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
			RedisURL: "redis://" + mr.Addr(),
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "pool-a"},
			},
			ResultPollTimeout: time.Second,
		}, testLogger(t))
		if err == nil {
			t.Fatal("expected error for empty consumer ID")
		}
	})

	t.Run("close releases resources", func(t *testing.T) {
		mr := miniredis.RunT(t)

		r, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
			RedisURL:   "redis://" + mr.Addr(),
			ConsumerID: testAsyncConsumerID,
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "pool-a"},
			},
			ResultPollTimeout: time.Second,
		}, testLogger(t))
		if err != nil {
			t.Fatalf("NewAsyncResolver: %v", err)
		}

		if err := r.Close(); err != nil {
			t.Fatalf("Close() returned error: %v", err)
		}
	})

	t.Run("SharedClientFor reuses the same client", func(t *testing.T) {
		mr := miniredis.RunT(t)

		r, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
			RedisURL:   "redis://" + mr.Addr(),
			ConsumerID: testAsyncConsumerID,
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "pool-a"},
			},
			ResultPollTimeout: time.Second,
		}, testLogger(t))
		if err != nil {
			t.Fatalf("NewAsyncResolver: %v", err)
		}

		client1 := r.SharedClientFor("model-a")
		client2 := r.SharedClientFor("model-a")
		if client1 != client2 {
			t.Fatal("expected same client from SharedClientFor")
		}
	})

	t.Run("isolates results by consumer while sharing requests", func(t *testing.T) {
		mr := miniredis.RunT(t)
		const (
			requestQueue = "llm-d-async:requests:shared-pool"
			resultQueue  = "llm-d-async:results:shared-pool"
		)

		newResolver := func(consumerID string) *AsyncGatewayResolver {
			r, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
				RedisURL:   "redis://" + mr.Addr(),
				ConsumerID: consumerID,
				Models: map[string]AsyncModelPoolConfig{
					"model-a": {
						PoolName:         "shared-pool",
						RequestQueueName: requestQueue,
						ResultQueueName:  resultQueue,
					},
				},
				ResultPollTimeout: time.Second,
			}, testLogger(t))
			if err != nil {
				t.Fatalf("NewAsyncResolver(context.Background(), %q): %v", consumerID, err)
			}
			t.Cleanup(func() { _ = r.Close() })
			return r
		}

		resolverA := newResolver("processor-a")
		resolverB := newResolver("processor-b")
		clientA := resolverA.SharedClientFor("model-a")
		clientB := resolverB.SharedClientFor("model-a")

		for _, submission := range []struct {
			client    AsyncInferenceClient
			requestID string
		}{
			{client: clientA, requestID: "request-a"},
			{client: clientB, requestID: "request-b"},
		} {
			if submitErr := submission.client.Submit(context.Background(), &GenerateRequest{
				RequestID: submission.requestID,
				Endpoint:  "/v1/chat/completions",
				Params:    map[string]any{"model": "model-a"},
			}); submitErr != nil {
				t.Fatalf("Submit(%q): %s", submission.requestID, submitErr.Message)
			}
		}

		members, err := mr.ZMembers(requestQueue)
		if err != nil {
			t.Fatalf("ZMembers(%q): %v", requestQueue, err)
		}
		if len(members) != 2 {
			t.Fatalf("shared request queue contains %d requests, want 2", len(members))
		}

		routes := make(map[string]string, len(members))
		for _, member := range members {
			var request asyncapi.InternalRequest
			if err := json.Unmarshal([]byte(member), &request); err != nil {
				t.Fatalf("unmarshal request: %v", err)
			}
			routes[request.PublicRequest.ReqID()] = request.ResultQueueName
		}

		queueA := resultQueue + ":processor-a"
		queueB := resultQueue + ":processor-b"
		if got := routes["request-a"]; got != queueA {
			t.Fatalf("request-a result queue = %q, want %q", got, queueA)
		}
		if got := routes["request-b"]; got != queueB {
			t.Fatalf("request-b result queue = %q, want %q", got, queueB)
		}

		pushResult := func(queue, requestID string) {
			payload, err := json.Marshal(asyncapi.ResultMessage{ID: requestID, Payload: `{"ok":true}`})
			if err != nil {
				t.Fatalf("marshal result: %v", err)
			}
			if _, err := mr.Lpush(queue, string(payload)); err != nil {
				t.Fatalf("LPUSH(%q): %v", queue, err)
			}
		}
		pushResult(queueB, "request-b")
		pushResult(queueA, "request-a")

		resultA, err := clientA.GetResult(context.Background())
		if err != nil {
			t.Fatalf("consumer A GetResult: %v", err)
		}
		if resultA.RequestID != "request-a" {
			t.Fatalf("consumer A received %q, want request-a", resultA.RequestID)
		}

		resultB, err := clientB.GetResult(context.Background())
		if err != nil {
			t.Fatalf("consumer B GetResult: %v", err)
		}
		if resultB.RequestID != "request-b" {
			t.Fatalf("consumer B received %q, want request-b", resultB.RequestID)
		}
	})
	t.Run("requires SQL URL for SQL transport", func(t *testing.T) {
		_, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
			Transport:         AsyncTransportSQL,
			ConsumerID:        testAsyncConsumerID,
			ResultPollTimeout: time.Second,
			Models: map[string]AsyncModelPoolConfig{
				"model-a": {PoolName: "pool-a"},
			},
		}, testLogger(t))
		if err == nil {
			t.Fatal("expected an error when SQL URL is missing")
		}
	})
	t.Run("SQL recovery requires a store", func(t *testing.T) {
		r := &AsyncGatewayResolver{
			transport:  AsyncTransportSQL,
			routeBases: map[string]string{"model-a": "results:model-a"},
		}
		if !r.SupportsResultRecovery() {
			t.Fatal("SQL resolver should support result recovery")
		}

		_, err := r.RecoveryClientFor("model-a", "processor-1")
		if err == nil {
			t.Fatal("expected SQL recovery without a store to fail")
		}
		if !strings.Contains(err.Error(), "SQL recovery route") {
			t.Fatalf("error = %q, want missing SQL recovery route", err)
		}
	})
}

func TestNewAsyncResolverSQLPostgres(t *testing.T) {
	sqlURL := os.Getenv("TEST_POSTGRES_URL")
	if sqlURL == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	migrateAsyncSQLSchema(t, sqlURL)

	r, err := NewAsyncResolver(context.Background(), AsyncClientConfig{
		Transport:         AsyncTransportSQL,
		SQLURL:            sqlURL,
		ConsumerID:        testAsyncConsumerID,
		ResultPollTimeout: time.Second,
		Models: map[string]AsyncModelPoolConfig{
			"model-a": {
				PoolName:         "sql-smoke-pool",
				RequestQueueName: "sql-smoke-request",
				ResultQueueName:  "sql-smoke-result",
			},
		},
	}, testLogger(t))
	if err != nil {
		t.Fatalf("NewAsyncResolver SQL: %v", err)
	}
	t.Cleanup(func() { _ = r.Close() })

	if r.SharedClientFor("model-a") == nil {
		t.Fatal("expected SQL async client for model-a")
	}
}

// migrateAsyncSQLSchema applies the sql transport schema the way an llm-d-async
// processor does at startup. producer-sql only checks the schema, so a producer
// cannot open a database no processor has migrated.
func migrateAsyncSQLSchema(t *testing.T, sqlURL string) {
	t.Helper()
	store, err := sqlqueue.Open(context.Background(), sqlURL, sqlqueue.WithMigrate())
	if err != nil {
		t.Fatalf("migrate async SQL schema: %v", err)
	}
	_ = store.Close()
}
