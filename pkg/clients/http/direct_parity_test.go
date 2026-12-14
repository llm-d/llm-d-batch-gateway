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

package http

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
)

// These vectors are also exercised through the Rust worker and real PostgreSQL.
func TestDirectDispatchParity(t *testing.T) {
	raw, err := os.ReadFile("../../../rust/crates/batch-gateway-worker/testdata/direct-dispatch.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors struct {
		HTTP []struct {
			Name       string `json:"name"`
			Statuses   []int  `json:"statuses"`
			Dropped    string `json:"dropped"`
			RetryAfter string `json:"retry_after"`
			Calls      int32  `json:"calls"`
			Final      int    `json:"final"`
			Capacity   bool   `json:"capacity"`
		} `json:"http"`
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	for _, tc := range vectors.HTTP {
		t.Run(tc.Name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				index := min(int(calls.Add(1))-1, len(tc.Statuses)-1)
				w.Header().Set(HeaderDroppedReason, tc.Dropped)
				w.Header().Set("Retry-After", tc.RetryAfter)
				w.WriteHeader(tc.Statuses[index])
				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			defer server.Close()
			client, err := NewHTTPClient(Config{BaseURL: server.URL, MaxRetries: 2, InitialBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond}, logr.Discard())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.Close() }()
			ctx, capacity := NewCapacityRetryContext(context.Background())
			_, status, err := client.Post(ctx, "/v1/chat/completions", map[string]string{"model": "test"}, nil, "parity")
			if err != nil || status != tc.Final || calls.Load() != tc.Calls || capacity() != tc.Capacity {
				t.Fatalf("status=%d calls=%d capacity=%v err=%v", status, calls.Load(), capacity(), err)
			}
		})
	}
}
