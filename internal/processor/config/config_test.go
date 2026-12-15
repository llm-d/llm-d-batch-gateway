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
	"time"

	"github.com/llm-d/llm-d-batch-gateway/internal/util/ptr"
	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

// validPerModelConfig returns a minimal valid per-model gateway config for tests.
//
//nolint:unused // legacy synchronous configuration tests
func validPerModelConfig() map[string]ModelGatewayConfig {
	return map[string]ModelGatewayConfig{
		"llama-3": {
			URL:            "http://llama-gw:8000",
			RequestTimeout: ptr.To(5 * time.Minute),
			MaxRetries:     ptr.To(3),
			InitialBackoff: ptr.To(1 * time.Second),
			MaxBackoff:     ptr.To(60 * time.Second),
		},
	}
}

// validGlobalConfig returns a minimal valid global gateway config for tests.
//
//nolint:unused // legacy synchronous configuration tests
func validGlobalConfig() *ModelGatewayConfig {
	return &ModelGatewayConfig{
		URL:            "http://global-gw:8000",
		RequestTimeout: ptr.To(5 * time.Minute),
		MaxRetries:     ptr.To(3),
		InitialBackoff: ptr.To(1 * time.Second),
		MaxBackoff:     ptr.To(60 * time.Second),
	}
}

func TestNewConfig_Defaults(t *testing.T) {
	c := NewConfig()
	if c == nil {
		t.Fatalf("NewConfig returned nil")
		return
	}

	if c.PollInterval != 5*time.Second {
		t.Fatalf("PollInterval = %v, want %v", c.PollInterval, 5*time.Second)
	}
	if c.TaskWaitTime != 1*time.Second {
		t.Fatalf("TaskWaitTime = %v, want %v", c.TaskWaitTime, 1*time.Second)
	}
	if c.NumWorkers != DefaultNumWorkers {
		t.Fatalf("NumWorkers = %d, want %d", c.NumWorkers, DefaultNumWorkers)
	}
	if c.WorkDirSizeLimit != DefaultWorkDirSizeLimit {
		t.Fatalf("WorkDirSizeLimit = %q, want %q", c.WorkDirSizeLimit, DefaultWorkDirSizeLimit)
	}
	if c.InputFileDiskBudgetPercent != DefaultInputFileDiskBudgetPercent {
		t.Fatalf("InputFileDiskBudgetPercent = %d, want %d", c.InputFileDiskBudgetPercent, DefaultInputFileDiskBudgetPercent)
	}
	if c.MaxInputFileSizeBytes != DefaultMaxInputFileSizeBytes {
		t.Fatalf("MaxInputFileSizeBytes = %d, want %d", c.MaxInputFileSizeBytes, DefaultMaxInputFileSizeBytes)
	}
	if c.Concurrency.Global != 100 {
		t.Fatalf("Concurrency.Global = %d, want %d", c.Concurrency.Global, 100)
	}
	if c.Concurrency.PerEndpoint != 10 {
		t.Fatalf("Concurrency.PerEndpoint = %d, want %d", c.Concurrency.PerEndpoint, 10)
	}
	if c.WorkDir == "" {
		t.Fatalf("WorkDir should not be empty")
	}
	if c.DBClientCfg.Type != "postgresql" {
		t.Fatalf("DBClientCfg.Type = %q, want %q", c.DBClientCfg.Type, "postgresql")
	}
	if c.Concurrency.Recovery != 5 {
		t.Fatalf("Concurrency.Recovery = %d, want %d", c.Concurrency.Recovery, 5)
	}
	if c.ModelGateways != nil {
		t.Fatalf("ModelGateways should be nil by default, got %v", c.ModelGateways)
	}
	if c.GlobalInferenceGateway != nil {
		t.Fatalf("GlobalInferenceGateway should be nil by default")
	}
	if c.SendFairnessHeader {
		t.Fatalf("SendFairnessHeader = true, want false by default")
	}
	if c.TenantMetadataKey != "" {
		t.Fatalf("TenantMetadataKey = %q, want empty (off) by default", c.TenantMetadataKey)
	}
	if c.RouteKeyMethod != RouteKeyMethodBare {
		t.Fatalf("RouteKeyMethod = %q, want empty (bare) by default", c.RouteKeyMethod)
	}

	want90Days := int64(90 * 24 * 60 * 60)
	if c.DefaultOutputExpirationSeconds != want90Days {
		t.Fatalf("DefaultOutputExpirationSeconds = %d, want %d", c.DefaultOutputExpirationSeconds, want90Days)
	}
	if c.AsyncDispatchConfig.ResultPollTimeout != 5*time.Second {
		t.Fatalf("AsyncDispatchConfig.ResultPollTimeout = %v, want %v", c.AsyncDispatchConfig.ResultPollTimeout, 5*time.Second)
	}
	if c.Resumable.LeaseDuration != 5*time.Minute {
		t.Fatalf("Resumable.LeaseDuration = %v, want %v", c.Resumable.LeaseDuration, 5*time.Minute)
	}
	if c.Resumable.CheckpointConcurrency != 64 {
		t.Fatalf("Resumable.CheckpointConcurrency = %d, want 64", c.Resumable.CheckpointConcurrency)
	}
	if c.Resumable.FinalizeConcurrency != 16 {
		t.Fatalf("Resumable.FinalizeConcurrency = %d, want 16", c.Resumable.FinalizeConcurrency)
	}
	if c.Resumable.FinalizeTimeout != 30*time.Minute {
		t.Fatalf("Resumable.FinalizeTimeout = %v, want %v", c.Resumable.FinalizeTimeout, 30*time.Minute)
	}
}

func TestProcessorConfig_Validate_Resumable(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*ResumableConfig)
		wantErr bool
	}{
		{name: "defaults are valid", mutate: func(*ResumableConfig) {}},
		{name: "zero lease duration", mutate: func(r *ResumableConfig) { r.LeaseDuration = 0 }, wantErr: true},
		{name: "negative lease duration", mutate: func(r *ResumableConfig) { r.LeaseDuration = -time.Second }, wantErr: true},
		{name: "sub-second lease duration", mutate: func(r *ResumableConfig) { r.LeaseDuration = 500 * time.Millisecond }, wantErr: true},
		{name: "non-whole-second lease duration", mutate: func(r *ResumableConfig) { r.LeaseDuration = 1500 * time.Millisecond }, wantErr: true},
		{name: "zero checkpoint concurrency", mutate: func(r *ResumableConfig) { r.CheckpointConcurrency = 0 }, wantErr: true},
		{name: "zero finalize concurrency", mutate: func(r *ResumableConfig) { r.FinalizeConcurrency = 0 }, wantErr: true},
		{name: "zero finalize timeout", mutate: func(r *ResumableConfig) { r.FinalizeTimeout = 0 }, wantErr: true},
		{name: "tuned values are valid", mutate: func(r *ResumableConfig) {
			r.LeaseDuration = time.Minute
			r.FinalizeConcurrency = 4
			r.FinalizeTimeout = 5 * time.Minute
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewConfig()
			c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{
				"model-a": {InferencePoolName: "pool-a"},
				"model-b": {InferencePoolName: "pool-b"},
			}
			c.NumWorkers = 5
			tt.mutate(&c.Resumable)

			err := c.Validate()
			if tt.wantErr && err == nil {
				t.Fatal("Validate() error = nil, want error")
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() unexpected error: %v", err)
			}
		})
	}
}

func TestProcessorConfig_Validate_ExtraEndpoints(t *testing.T) {
	c := NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.ExtraEndpoints = []string{"/v1/classify", "/v1/pooling"}
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() unexpected error: %v", err)
	}

	c.ExtraEndpoints = []string{"/v1/classify?mode=test"}
	if err := c.Validate(); err == nil {
		t.Fatal("Validate() expected error for invalid extra endpoint")
	}
}

func TestProcessorConfig_Validate_MediaEndpointsNeedAsync(t *testing.T) {
	media := []string{"/v1/audio/transcriptions", "/v1/audio/translations", "/v1/images/edits"}
	tests := []struct {
		name    string
		extra   []string
		wantErr bool
	}{
		{name: "async with media endpoints", extra: media},
		{name: "async with a prefixed media endpoint", extra: []string{"/api/v1/audio/transcriptions"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewConfig()
			c.ExtraEndpoints = tt.extra
			c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"whisper": {InferencePoolName: "pool-a"}}
			err := c.Validate()
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() unexpected error: %v", err)
			}
		})
	}
}

func TestProcessorConfig_Validate_FileClientType(t *testing.T) {
	tests := []struct {
		ftype   string
		wantErr bool
	}{
		{ftype: "fs"},
		{ftype: "s3"},
		{ftype: "gcs"},
		{ftype: "mock"},
		{ftype: "", wantErr: true},
		{ftype: "xyz", wantErr: true},
	}
	for _, tt := range tests {
		t.Run("type="+tt.ftype, func(t *testing.T) {
			c := NewConfig()
			c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
			c.FileClientCfg.Type = tt.ftype

			err := c.Validate()
			if tt.wantErr && err == nil {
				t.Fatalf("Validate() error = nil, want error for file_client.type %q", tt.ftype)
			}
			if !tt.wantErr && err != nil {
				t.Fatalf("Validate() unexpected error for file_client.type %q: %v", tt.ftype, err)
			}
		})
	}
}

func TestProcessorConfig_Validate_PostgreSQLPoolMaxConnections(t *testing.T) {
	tests := []struct {
		name           string
		maxConnections int
		wantErr        bool
	}{
		{name: "default keeps the pgx default", maxConnections: 0},
		{name: "explicit value", maxConnections: 8},
		{name: "negative is rejected", maxConnections: -1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewConfig()
			c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
			c.DBClientCfg.PostgreSQLCfg.Pool.MaxConnections = tt.maxConnections

			err := c.Validate()
			if tt.wantErr {
				if err == nil || !strings.Contains(err.Error(), "db_client.postgresql.pool") {
					t.Fatalf("Validate() error = %v, want db_client.postgresql.pool error", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("Validate() unexpected error: %v", err)
			}
		})
	}
}

func TestProcessorConfig_EffectiveNumWorkers(t *testing.T) {
	tests := []struct {
		name      string
		workers   int
		sizeLimit string
		percent   int
		fileSize  int64
		want      int
		wantErr   bool
	}{
		{name: "default chart capacity caps twenty workers at five", workers: 20, sizeLimit: "10Gi", percent: 10, want: 5},
		{name: "configured workers remain the lower cap", workers: 4, sizeLimit: "10Gi", percent: 10, want: 4},
		{name: "larger input budget allows all configured workers", workers: 20, sizeLimit: "10Gi", percent: 50, want: 20},
		{name: "larger allowed input reduces the cap", workers: 20, sizeLimit: "10Gi", percent: 10, fileSize: 512 << 20, want: 2},
		{name: "budget too small for one file is rejected", workers: 20, sizeLimit: "1Gi", percent: 10, wantErr: true},
		{name: "invalid percentage is rejected", workers: 20, sizeLimit: "10Gi", percent: 0, wantErr: true},
		{name: "invalid size is rejected", workers: 20, sizeLimit: "not-a-size", percent: 10, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := NewConfig()
			cfg.NumWorkers = tt.workers
			cfg.WorkDirSizeLimit = tt.sizeLimit
			cfg.InputFileDiskBudgetPercent = tt.percent
			if tt.fileSize != 0 {
				cfg.MaxInputFileSizeBytes = tt.fileSize
			}

			got, err := cfg.EffectiveNumWorkers()
			if tt.wantErr {
				if err == nil {
					t.Fatal("EffectiveNumWorkers() error = nil, want error")
				}
				return
			}
			if err != nil {
				t.Fatalf("EffectiveNumWorkers() error = %v", err)
			}
			if got != tt.want {
				t.Fatalf("EffectiveNumWorkers() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestProcessorConfig_Validate_WorkDirEmpty(t *testing.T) {
	c := NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.WorkDir = ""
	if err := c.Validate(); err == nil {
		t.Fatalf("Validate() expected error for empty WorkDir, got nil")
	}
}

func TestProcessorConfig_Validate_TaskWaitTimeMustBeShorterThanPollInterval(t *testing.T) {
	c := NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.DBClientCfg.Type = "mock"
	c.PollInterval = 1 * time.Second
	c.TaskWaitTime = 1 * time.Second
	if err := c.Validate(); err == nil {
		t.Fatalf("Validate() expected error when task_wait_time >= poll_interval, got nil")
	}

	c.TaskWaitTime = 500 * time.Millisecond
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() unexpected error when task_wait_time < poll_interval: %v", err)
	}
}

func TestProcessorConfig_Validate_MinimumValueChecks(t *testing.T) {
	c := NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.NumWorkers = 0
	if err := c.Validate(); err == nil {
		t.Fatalf("Validate() expected error for num_workers <= 0, got nil")
	}

	c = NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.Concurrency.Global = 0
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() should ignore legacy concurrency.global: %v", err)
	}

	c = NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.Concurrency.PerEndpoint = 0
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() should ignore legacy concurrency.per_endpoint: %v", err)
	}

	c = NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.ShutdownTimeout = 0
	if err := c.Validate(); err == nil {
		t.Fatalf("Validate() expected error for shutdown_timeout <= 0, got nil")
	}

	c = NewConfig()
	c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
	c.Concurrency.Recovery = 0
	if err := c.Validate(); err == nil {
		t.Fatalf("Validate() expected error for concurrency.recovery <= 0, got nil")
	}

	c = NewConfig()
	c.AsyncDispatchConfig.Models = nil
	if err := c.Validate(); err == nil {
		t.Fatalf("Validate() expected error for missing async models, got nil")
	}
}

func TestProcessorConfig_AsyncTransportAndPollIntervalFlowFromYAML(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	const yamlData = `
async_dispatch:
  transport: sql
  poll_interval: 275ms
  max_connections: 7
  result_poll_timeout: 11s
  gcs_signed_url_hosts:
    - storage.googleapis.com
  models:
    model-a:
      inference_pool_name: pool-a
      provider: whisper
      request_queue_name: "custom:requests"
      result_queue_name: "custom:results"
`
	if err := os.WriteFile(path, []byte(yamlData), 0o600); err != nil {
		t.Fatalf("write YAML: %v", err)
	}

	cfg := NewConfig()
	if err := cfg.LoadFromYAML(path); err != nil {
		t.Fatalf("LoadFromYAML: %v", err)
	}
	if cfg.AsyncDispatchConfig.Transport != inference.AsyncTransportSQL {
		t.Fatalf("parsed transport = %q, want %q", cfg.AsyncDispatchConfig.Transport, inference.AsyncTransportSQL)
	}
	if cfg.AsyncDispatchConfig.PollInterval != 275*time.Millisecond {
		t.Fatalf("parsed poll interval = %v, want 275ms", cfg.AsyncDispatchConfig.PollInterval)
	}
	if cfg.AsyncDispatchConfig.MaxConnections != 7 {
		t.Fatalf("parsed max connections = %d, want 7", cfg.AsyncDispatchConfig.MaxConnections)
	}
	if len(cfg.AsyncDispatchConfig.GCSSignedURLHosts) != 1 || cfg.AsyncDispatchConfig.GCSSignedURLHosts[0] != "storage.googleapis.com" {
		t.Fatalf("parsed GCS signed URL hosts = %v, want [storage.googleapis.com]", cfg.AsyncDispatchConfig.GCSSignedURLHosts)
	}
	if got := cfg.AsyncProviderFor("model-a"); got != "whisper" {
		t.Fatalf("parsed provider = %q, want %q", got, "whisper")
	}

	resolved, err := ResolveModelGateways(cfg)
	if err != nil {
		t.Fatalf("ResolveModelGateways: %v", err)
	}
	if resolved.Async == nil {
		t.Fatal("expected resolved async configuration")
	}
	if resolved.Async.Transport != inference.AsyncTransportSQL {
		t.Fatalf("resolved transport = %q, want %q", resolved.Async.Transport, inference.AsyncTransportSQL)
	}
	if resolved.Async.PollInterval != 275*time.Millisecond {
		t.Fatalf("resolved poll interval = %v, want 275ms", resolved.Async.PollInterval)
	}
	if resolved.Async.MaxConnections != 7 {
		t.Fatalf("resolved max connections = %d, want 7", resolved.Async.MaxConnections)
	}
	if resolved.Async.ResultPollTimeout != 11*time.Second {
		t.Fatalf("resolved result poll timeout = %v, want 11s", resolved.Async.ResultPollTimeout)
	}
	if resolved.Async.Models["model-a"].PoolName != "pool-a" {
		t.Fatalf("resolved model pool = %q, want pool-a", resolved.Async.Models["model-a"].PoolName)
	}
	if resolved.Async.Models["model-a"].RequestQueueName != "custom:requests" {
		t.Fatalf("resolved request queue = %q, want custom:requests", resolved.Async.Models["model-a"].RequestQueueName)
	}
	if resolved.Async.Models["model-a"].ResultQueueName != "custom:results" {
		t.Fatalf("resolved result queue = %q, want custom:results", resolved.Async.Models["model-a"].ResultQueueName)
	}
}

func TestValidate_RouteKeyMethod(t *testing.T) {
	base := func() *ProcessorConfig {
		c := NewConfig()
		c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a"}}
		return c
	}

	c := base()
	if err := c.Validate(); err != nil {
		t.Fatalf("Validate() unexpected error for default route_key_method: %v", err)
	}

	c = base()
	c.RouteKeyMethod = RouteKeyMethodTenant
	if err := c.Validate(); err == nil || !strings.Contains(err.Error(), "not supported with async-only dispatch") {
		t.Fatalf("Validate() error = %v, want async-only route_key_method rejection", err)
	}

	c = base()
	c.RouteKeyMethod = RouteKeyMethod("geography")
	if err := c.Validate(); err == nil {
		t.Fatal("Validate() expected error for unknown route_key_method, got nil")
	}
}

func TestValidate_TenantMetadataKey(t *testing.T) {
	tests := []struct {
		name          string
		key           string
		async         bool
		modelProvider string
		wantErr       bool
	}{
		{name: "empty", key: "", wantErr: false},
		{name: "userid", key: "userid", wantErr: false},
		{name: "tenant_id", key: "tenant_id", wantErr: false},
		// Trace context injection would overwrite the tenant under these keys.
		{name: "traceparent", key: "traceparent", wantErr: true},
		{name: "tracestate", key: "tracestate", wantErr: true},
		{name: "TraceParent", key: "TraceParent", wantErr: true},
		{name: "provider without model providers", key: "provider", wantErr: false},
		{name: "provider without async model providers", key: "provider", async: true, wantErr: false},
		{name: "provider with async model provider", key: "provider", async: true, modelProvider: "whisper-file", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := NewConfig()
			c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{"model-a": {InferencePoolName: "pool-a", Provider: tt.modelProvider}}
			c.TenantMetadataKey = tt.key
			if err := c.Validate(); (err != nil) != tt.wantErr {
				t.Fatalf("Validate() with tenant_metadata_key %q: err = %v, wantErr %v", tt.key, err, tt.wantErr)
			}
		})
	}
}

func TestProcessorConfig_Validate_AsyncDispatch(t *testing.T) {
	validAsyncConfig := func() *ProcessorConfig {
		c := NewConfig()
		c.AsyncDispatchConfig = AsyncDispatchConfig{
			MaxConnections:    inference.DefaultSQLMaxConns,
			ResultPollTimeout: 5 * time.Second,
			PollInterval:      time.Second,
			Models: map[string]AsyncModelConfig{
				"llama-3": {InferencePoolName: "pool-a"},
			},
		}
		return c
	}

	tests := []struct {
		name           string
		mutate         func(*ProcessorConfig)
		wantErr        bool
		wantErrContain string
	}{
		{
			name:    "valid async config",
			mutate:  func(_ *ProcessorConfig) {},
			wantErr: false,
		},
		{
			name: "SQL transport is valid",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Transport = inference.AsyncTransportSQL
			},
			wantErr: false,
		},
		{
			name: "SQL transport requires max connections",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Transport = inference.AsyncTransportSQL
				c.AsyncDispatchConfig.MaxConnections = 0
			},
			wantErr: true,
		},
		{
			name: "redis transport ignores max connections",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.MaxConnections = 0
			},
			wantErr: false,
		},
		{
			name: "unknown async transport rejected",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Transport = "unknown"
			},
			wantErr: true,
		},
		{
			name:    "async zero result_poll_timeout",
			mutate:  func(c *ProcessorConfig) { c.AsyncDispatchConfig.ResultPollTimeout = 0 },
			wantErr: true,
		},
		{
			name:    "async zero poll_interval",
			mutate:  func(c *ProcessorConfig) { c.AsyncDispatchConfig.PollInterval = 0 },
			wantErr: true,
		},
		{
			name: "async missing inference_pool_name",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{
					"llama-3": {InferencePoolName: ""},
				}
			},
			wantErr: true,
		},
		{
			name:           "async provider with surrounding whitespace rejected",
			wantErr:        true,
			wantErrContain: `for Helm field processor.config.asyncDispatch.models.llama-3.provider: remove leading and trailing spaces`,
			mutate: func(c *ProcessorConfig) {
				model := c.AsyncDispatchConfig.Models["llama-3"]
				model.Provider = "whisper-file "
				c.AsyncDispatchConfig.Models["llama-3"] = model
			},
		},
		{
			name: "async global gateway rejected",
			mutate: func(c *ProcessorConfig) {
				c.GlobalInferenceGateway = &ModelGatewayConfig{URL: "http://gw:8000"}
			},
			wantErr: true,
		},
		{
			name: "async no models configured",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Models = nil
			},
			wantErr: true,
		},
		{
			name:    "async negative result_poll_timeout",
			mutate:  func(c *ProcessorConfig) { c.AsyncDispatchConfig.ResultPollTimeout = -1 * time.Second },
			wantErr: true,
		},
		{
			name: "async multiple models all valid",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{
					"llama-3": {InferencePoolName: "pool-a"},
					"mistral": {InferencePoolName: "pool-b"},
				}
			},
			wantErr: false,
		},
		{
			name: "async one model missing inference_pool_name among multiple",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{
					"llama-3": {InferencePoolName: "pool-a"},
					"mistral": {InferencePoolName: ""},
				}
			},
			wantErr: true,
		},
		{
			name: "async explicit queue names accepted",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{
					"llama-3": {
						InferencePoolName: "pool-a",
						RequestQueueName:  "custom:req:a",
						ResultQueueName:   "custom:res:a",
					},
				}
			},
			wantErr: false,
		},
		{
			name: "async partial queue names rejected",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.Models = map[string]AsyncModelConfig{
					"llama-3": {
						InferencePoolName: "pool-a",
						RequestQueueName:  "custom:req:a",
					},
				}
			},
			wantErr: true,
		},
		{
			name:           "async GCS host with URL rejected",
			wantErr:        true,
			wantErrContain: `invalid value "https://storage.googleapis.com" for Helm field processor.config.asyncDispatch.gcsSignedURLHosts`,
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.GCSSignedURLHosts = []string{"https://storage.googleapis.com"}
			},
		},
		{
			name: "async GCS host with path rejected",
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.GCSSignedURLHosts = []string{"storage.googleapis.com/bucket"}
			},
			wantErr: true,
		},
		{
			name:           "async GCS wildcard host rejected",
			wantErr:        true,
			wantErrContain: `invalid value "*.storage.googleapis.com" for Helm field processor.config.asyncDispatch.gcsSignedURLHosts`,
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.GCSSignedURLHosts = []string{"*.storage.googleapis.com"}
			},
		},
		{
			name:           "async GCS host with whitespace rejected",
			wantErr:        true,
			wantErrContain: `invalid value "storage .googleapis.com" for Helm field processor.config.asyncDispatch.gcsSignedURLHosts`,
			mutate: func(c *ProcessorConfig) {
				c.AsyncDispatchConfig.GCSSignedURLHosts = []string{"storage .googleapis.com"}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := validAsyncConfig()
			tt.mutate(c)
			err := c.Validate()
			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr = %v", err, tt.wantErr)
			}
			if tt.wantErrContain != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErrContain)) {
				t.Fatalf("Validate() error = %v, want it to contain %q", err, tt.wantErrContain)
			}
		})
	}
}

func TestResolveModelGateways_Async(t *testing.T) {
	t.Run("populates Async field", func(t *testing.T) {
		cfg := NewConfig()
		cfg.AsyncDispatchConfig = AsyncDispatchConfig{
			ResultPollTimeout: 10 * time.Second,
			Models: map[string]AsyncModelConfig{
				"model-a": {InferencePoolName: "pool-a"},
				"model-b": {InferencePoolName: "pool-b"},
			},
		}

		resolved, err := ResolveModelGateways(cfg)
		if err != nil {
			t.Fatalf("ResolveModelGateways() error: %v", err)
		}

		if resolved.Async == nil {
			t.Fatal("expected Async to be set")
		}
		if resolved.Global != nil {
			t.Error("expected Global to be nil in async mode")
		}
		if resolved.PerModel != nil {
			t.Error("expected PerModel to be nil in async mode")
		}
		if len(resolved.Async.Models) != 2 {
			t.Fatalf("Models count = %d, want 2", len(resolved.Async.Models))
		}
		if resolved.Async.Models["model-a"].PoolName != "pool-a" {
			t.Errorf("Models[model-a].PoolName = %q, want %q", resolved.Async.Models["model-a"].PoolName, "pool-a")
		}
		if resolved.Async.Models["model-b"].PoolName != "pool-b" {
			t.Errorf("Models[model-b].PoolName = %q, want %q", resolved.Async.Models["model-b"].PoolName, "pool-b")
		}
		if resolved.Async.ResultPollTimeout != 10*time.Second {
			t.Errorf("ResultPollTimeout = %v, want %v", resolved.Async.ResultPollTimeout, 10*time.Second)
		}
	})

	t.Run("passes explicit queue names through", func(t *testing.T) {
		cfg := NewConfig()
		cfg.AsyncDispatchConfig = AsyncDispatchConfig{
			ResultPollTimeout: 10 * time.Second,
			Models: map[string]AsyncModelConfig{
				"model-a": {
					InferencePoolName: "pool-a",
					RequestQueueName:  "custom:req:a",
					ResultQueueName:   "custom:res:a",
				},
			},
		}

		resolved, err := ResolveModelGateways(cfg)
		if err != nil {
			t.Fatalf("ResolveModelGateways() error: %v", err)
		}

		m := resolved.Async.Models["model-a"]
		if m.RequestQueueName != "custom:req:a" {
			t.Errorf("RequestQueueName = %q, want %q", m.RequestQueueName, "custom:req:a")
		}
		if m.ResultQueueName != "custom:res:a" {
			t.Errorf("ResultQueueName = %q, want %q", m.ResultQueueName, "custom:res:a")
		}
	})

}
