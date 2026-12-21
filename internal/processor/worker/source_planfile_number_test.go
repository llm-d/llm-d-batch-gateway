package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/llm-d/llm-d-batch-gateway/internal/shared/openai"
	batch_types "github.com/llm-d/llm-d-batch-gateway/internal/shared/types"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
)

func TestDecodeRequestLine(t *testing.T) {
	const valid = `{"custom_id":"req-1","method":"POST","url":"/v1/chat/completions","body":{"model":"m","max_tokens":1e400}}`
	var req batch_types.Request
	if err := decodeRequestLine([]byte(valid), &req); err != nil {
		t.Fatalf("decode valid line: %v", err)
	}
	if got, ok := req.Body["max_tokens"].(json.Number); !ok || got.String() != "1e400" {
		t.Fatalf("max_tokens = %#v, want json.Number 1e400", req.Body["max_tokens"])
	}

	for name, line := range map[string]string{
		"trailing garbage": valid + ` xyz`,
		"second object":    valid + ` {}`,
		"truncated":        valid[:len(valid)-1],
		"custom_id type":   `{"custom_id":123,"method":"POST","url":"/v1/chat/completions","body":{}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var req batch_types.Request
			if err := decodeRequestLine([]byte(line), &req); err == nil {
				t.Fatalf("decodeRequestLine(%q) succeeded, want an error", line)
			}
		})
	}
}

// TestRunJob_Resumable_BodyNumbersForwardedAsWritten runs a 3-line batch whose
// second line carries a body number that a float64 cannot hold exactly.
// Ingestion decodes only model, stream and messages, so it accepts the line.
// The source must decode it too, dispatch it, and forward the number as written.
func TestRunJob_Resumable_BodyNumbersForwardedAsWritten(t *testing.T) {
	for _, arm := range []struct{ name, field, value string }{
		{"max_tokens-16", "max_tokens", "16"},
		{"max_tokens-1e400", "max_tokens", "1e400"},
		{"seed-above-2^53", "seed", "9007199254740993"},
	} {
		t.Run(arm.name, func(t *testing.T) {
			const jobID = "job-body-numbers"
			env := setupDurableJob(t, jobID, []string{"test-model", "test-model", "test-model"})
			ctx := context.Background()

			folder, _ := ucom.GetFolderNameByTenantID("tenant-1")
			name := ucom.FileStorageName("file-input-"+jobID, "input.jsonl")
			if err := env.filesClient.Delete(ctx, name, folder); err != nil {
				t.Fatalf("delete: %v", err)
			}
			in := durableInputLine("test-model", "req-1") +
				`{"custom_id":"req-2","method":"POST","url":"/v1/chat/completions","body":{"model":"test-model","` +
				arm.field + `":` + arm.value + `,"messages":[{"role":"user","content":"hi"}]}}` + "\n" +
				durableInputLine("test-model", "req-3")
			if _, err := env.filesClient.Store(ctx, name, folder, 0, 0, bytes.NewReader([]byte(in))); err != nil {
				t.Fatalf("store: %v", err)
			}

			var mu sync.Mutex
			var payloads []string
			stop := make(chan struct{})
			defer close(stop)
			go func() {
				for {
					select {
					case req := <-env.asyncClient.submittedCh:
						payload, err := json.Marshal(req.Params)
						if err != nil {
							t.Errorf("marshal params: %v", err)
						}
						mu.Lock()
						payloads = append(payloads, string(payload))
						mu.Unlock()
						env.asyncClient.deliver(req.RequestID, map[string]any{"choices": []any{map[string]any{"text": "ok"}}})
					case <-stop:
						return
					}
				}
			}()

			env.runJob(t)
			time.Sleep(100 * time.Millisecond)

			if status := durableJobStatus(t, env).Status; status != openai.BatchStatusCompleted {
				t.Fatalf("batch status is %q, want %q", status, openai.BatchStatusCompleted)
			}
			es, err := env.resumable.EntryResumeState(ctx, jobID)
			if err != nil {
				t.Fatalf("entry resume state: %v", err)
			}
			if es.Completed != 3 || es.Pending != 0 || es.Failed != 0 {
				t.Fatalf("entries: completed=%d pending=%d failed=%d, want 3/0/0", es.Completed, es.Pending, es.Failed)
			}

			mu.Lock()
			defer mu.Unlock()
			found := false
			for _, p := range payloads {
				var fields map[string]json.RawMessage
				if err := json.Unmarshal([]byte(p), &fields); err != nil {
					t.Fatalf("decode dispatched body %s: %v", p, err)
				}
				if string(fields[arm.field]) == arm.value {
					found = true
				}
			}
			if !found {
				t.Fatalf("no dispatched body has %s exactly %s; bodies: %v", arm.field, arm.value, payloads)
			}
		})
	}
}
