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

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

func TestRedisPayloadKeysConfiguration(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setting string
		want    bool
	}{
		{name: "omitted remains inline"},
		{name: "explicit false remains inline", setting: "  redis_payload_keys: false\n"},
		{name: "enabled uses payload references", setting: "  redis_payload_keys: true\n", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			data := "dispatch_mode: async\nasync_dispatch:\n  transport: redis-sortedset\n" + tc.setting +
				"  models:\n    model-a:\n      inference_pool_name: pool-a\n"
			if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
				t.Fatal(err)
			}
			cfg := NewConfig()
			if err := cfg.LoadFromYAML(path); err != nil {
				t.Fatal(err)
			}
			if err := cfg.Validate(); err != nil {
				t.Fatal(err)
			}
			if cfg.AsyncDispatchConfig.RedisPayloadKeys != tc.want {
				t.Fatalf("parsed RedisPayloadKeys = %v, want %v", cfg.AsyncDispatchConfig.RedisPayloadKeys, tc.want)
			}
			resolved, err := ResolveModelGateways(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if resolved.Async == nil || resolved.Async.RedisPayloadKeys != tc.want {
				t.Fatalf("resolved async config = %+v, want RedisPayloadKeys %v", resolved.Async, tc.want)
			}
		})
	}
}

func TestRedisPayloadKeysRejectsSQLTransport(t *testing.T) {
	cfg := NewConfig()
	cfg.DispatchMode = DispatchModeAsync
	cfg.AsyncDispatchConfig.Transport = inference.AsyncTransportSQL
	cfg.AsyncDispatchConfig.RedisPayloadKeys = true
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "redis_payload_keys requires transport redis-sortedset") {
		t.Fatalf("expected transport mismatch error, got %v", err)
	}
}
