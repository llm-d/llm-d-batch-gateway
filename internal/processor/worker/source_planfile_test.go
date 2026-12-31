package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr"

	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/pipeline"
	batch_types "github.com/llm-d/llm-d-batch-gateway/internal/shared/types"
	"github.com/llm-d/llm-d-batch-gateway/pkg/clients/inference"
)

func TestMergeHeaders(t *testing.T) {
	t.Run("no SLO no objective no fairness leaves headers unchanged", func(t *testing.T) {
		s := &PlanFileSource{
			cfg:    config.NewConfig(),
			logger: logr.Discard(),
		}
		got := s.mergeHeaders(nil, "m1")
		if _, ok := got[sloTTFTMSHeader]; ok {
			t.Fatalf("unexpected %s without SLO", sloTTFTMSHeader)
		}
		if _, ok := got[sloTTFTMSCurrentHeader]; ok {
			t.Fatalf("unexpected %s without SLO", sloTTFTMSCurrentHeader)
		}
		if _, ok := got[inferenceObjectiveHeader]; ok {
			t.Fatal("unexpected inference objective header")
		}
		if _, ok := got[inferenceObjectiveCurrentHeader]; ok {
			t.Fatal("unexpected current inference objective header")
		}
		for _, name := range []string{fairnessIDHeader, "x-gateway-inference-fairness-id"} {
			if _, ok := got[name]; ok {
				t.Fatalf("unexpected %s", name)
			}
		}
	})

	t.Run("SLO deadline remaining milliseconds", func(t *testing.T) {
		want := 5*time.Second + 100*time.Millisecond
		s := &PlanFileSource{
			cfg:         config.NewConfig(),
			sloDeadline: time.Now().Add(want),
			logger:      logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		got, err := strconv.ParseInt(h[sloTTFTMSHeader], 10, 64)
		if err != nil {
			t.Fatalf("parse header: %v", err)
		}
		if h[sloTTFTMSCurrentHeader] != h[sloTTFTMSHeader] {
			t.Fatalf("%s = %q, want %q (same as the alias)",
				sloTTFTMSCurrentHeader, h[sloTTFTMSCurrentHeader], h[sloTTFTMSHeader])
		}
		const slackMs int64 = 150
		hi := want.Milliseconds()
		lo := hi - slackMs
		if got < lo || got > hi {
			t.Fatalf("x-slo-ttft-ms = %d, want in [%d, %d]", got, lo, hi)
		}
	})

	t.Run("SLO deadline in the past omits header", func(t *testing.T) {
		s := &PlanFileSource{
			cfg:         config.NewConfig(),
			sloDeadline: time.Now().Add(-time.Second),
			logger:      logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		if _, ok := h[sloTTFTMSHeader]; ok {
			t.Fatalf("unexpected %s with expired deadline", sloTTFTMSHeader)
		}
		if _, ok := h[sloTTFTMSCurrentHeader]; ok {
			t.Fatalf("unexpected %s with expired deadline", sloTTFTMSCurrentHeader)
		}
	})

	t.Run("preserves existing headers", func(t *testing.T) {
		s := &PlanFileSource{
			cfg:         config.NewConfig(),
			sloDeadline: time.Now().Add(time.Minute),
			logger:      logr.Discard(),
		}
		h := s.mergeHeaders(map[string]string{"a": "b"}, "m1")
		if h["a"] != "b" {
			t.Fatal("lost existing header")
		}
		if _, ok := h[sloTTFTMSHeader]; !ok {
			t.Fatal("SLO header missing")
		}
	})

	t.Run("per-model inference objective set", func(t *testing.T) {
		cfg := config.NewConfig()
		cfg.DispatchMode = config.DispatchModeSync
		cfg.ModelGateways = map[string]config.ModelGatewayConfig{
			"m1": {
				URL:                "http://gw:8000",
				InferenceObjective: "batch-sheddable-a",
			},
		}
		s := &PlanFileSource{
			cfg:    cfg,
			logger: logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		if h[inferenceObjectiveHeader] != "batch-sheddable-a" {
			t.Fatalf("objective = %q, want %q", h[inferenceObjectiveHeader], "batch-sheddable-a")
		}
		if h[inferenceObjectiveCurrentHeader] != "batch-sheddable-a" {
			t.Fatalf("%s = %q, want %q",
				inferenceObjectiveCurrentHeader, h[inferenceObjectiveCurrentHeader], "batch-sheddable-a")
		}
	})

	t.Run("caller-supplied objective alias is overwritten", func(t *testing.T) {
		cfg := config.NewConfig()
		cfg.DispatchMode = config.DispatchModeSync
		cfg.ModelGateways = map[string]config.ModelGatewayConfig{
			"m1": {
				URL:                "http://gw:8000",
				InferenceObjective: "batch-sheddable-a",
			},
		}
		s := &PlanFileSource{
			cfg:    cfg,
			logger: logr.Discard(),
		}
		h := s.mergeHeaders(map[string]string{
			inferenceObjectiveHeader:        "interactive-default",
			inferenceObjectiveCurrentHeader: "interactive-default",
		}, "m1")
		if h[inferenceObjectiveHeader] != "batch-sheddable-a" || h[inferenceObjectiveCurrentHeader] != "batch-sheddable-a" {
			t.Fatalf("objective kept the caller value: %q / %q",
				h[inferenceObjectiveCurrentHeader], h[inferenceObjectiveHeader])
		}
	})

	t.Run("no per-model objective omits header", func(t *testing.T) {
		cfg := config.NewConfig()
		cfg.DispatchMode = config.DispatchModeSync
		cfg.ModelGateways = map[string]config.ModelGatewayConfig{
			"m1": {URL: "http://gw:8000"},
		}
		s := &PlanFileSource{
			cfg:    cfg,
			logger: logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		if _, ok := h[inferenceObjectiveHeader]; ok {
			t.Fatal("objective header should not be set when empty")
		}
	})

	t.Run("fairness header sent when enabled and tenantID non-empty", func(t *testing.T) {
		cfg := config.NewConfig()
		cfg.SendFairnessHeader = true
		s := &PlanFileSource{
			cfg:      cfg,
			tenantID: "tenant-x",
			logger:   logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		if got := h["x-llm-d-inference-fairness-id"]; got != "tenant-x" {
			t.Fatalf("fairness header = %q, want %q", got, "tenant-x")
		}
		if got, ok := h["x-gateway-inference-fairness-id"]; ok {
			t.Fatalf("deprecated fairness header alias = %q, want absent", got)
		}
	})

	t.Run("fairness header not sent when disabled", func(t *testing.T) {
		cfg := config.NewConfig()
		cfg.SendFairnessHeader = false
		s := &PlanFileSource{
			cfg:      cfg,
			tenantID: "tenant-x",
			logger:   logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		for _, name := range []string{fairnessIDHeader, "x-gateway-inference-fairness-id"} {
			if _, ok := h[name]; ok {
				t.Fatalf("%s should not be set when SendFairnessHeader=false", name)
			}
		}
	})

	t.Run("fairness header not sent when tenantID empty", func(t *testing.T) {
		cfg := config.NewConfig()
		cfg.SendFairnessHeader = true
		s := &PlanFileSource{
			cfg:    cfg,
			logger: logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		for _, name := range []string{fairnessIDHeader, "x-gateway-inference-fairness-id"} {
			if _, ok := h[name]; ok {
				t.Fatalf("%s should not be set when tenantID is empty", name)
			}
		}
	})

	for _, tc := range []struct {
		name      string
		forwarded string
	}{
		{name: "lowercase", forwarded: fairnessIDHeader},
		{name: "canonical case", forwarded: "X-Llm-D-Inference-Fairness-Id"},
		{name: "uppercase", forwarded: "X-LLM-D-INFERENCE-FAIRNESS-ID"},
	} {
		t.Run("fairness header honors pass-through value under "+tc.name, func(t *testing.T) {
			cfg := config.NewConfig()
			cfg.SendFairnessHeader = true
			s := &PlanFileSource{
				cfg:      cfg,
				tenantID: "real-tenant",
				logger:   logr.Discard(),
			}
			passThrough := map[string]string{
				tc.forwarded: "caller-tenant",
				"x-custom":   "keep-me",
			}
			h := s.mergeHeaders(passThrough, "m1")
			if got := h[tc.forwarded]; got != "caller-tenant" {
				t.Fatalf("%s = %q, want pass-through %q", tc.forwarded, got, "caller-tenant")
			}
			if tc.forwarded != fairnessIDHeader {
				if got, ok := h[fairnessIDHeader]; ok {
					t.Fatalf("%s = %q, want absent when caller passed %s", fairnessIDHeader, got, tc.forwarded)
				}
			}
			if got, ok := h["x-gateway-inference-fairness-id"]; ok {
				t.Fatalf("deprecated fairness alias = %q, want absent", got)
			}
			if h["x-custom"] != "keep-me" {
				t.Fatal("non-conflicting pass-through header was lost")
			}
		})
	}

	for _, tc := range []struct {
		name      string
		forwarded string
	}{
		{name: "lowercase", forwarded: "x-gateway-inference-fairness-id"},
		{name: "canonical case", forwarded: "X-Gateway-Inference-Fairness-Id"},
	} {
		t.Run("legacy alias pass-through does not suppress current fairness header under "+tc.name, func(t *testing.T) {
			cfg := config.NewConfig()
			cfg.SendFairnessHeader = true
			s := &PlanFileSource{
				cfg:      cfg,
				tenantID: "real-tenant",
				logger:   logr.Discard(),
			}
			passThrough := map[string]string{
				tc.forwarded: "caller-tenant",
				"x-custom":   "keep-me",
			}
			h := s.mergeHeaders(passThrough, "m1")
			if got := h[tc.forwarded]; got != "caller-tenant" {
				t.Fatalf("%s = %q, want pass-through %q", tc.forwarded, got, "caller-tenant")
			}
			if got := h[fairnessIDHeader]; got != "real-tenant" {
				t.Fatalf("%s = %q, want %q", fairnessIDHeader, got, "real-tenant")
			}
			if h["x-custom"] != "keep-me" {
				t.Fatal("non-conflicting pass-through header was lost")
			}
		})
	}

	t.Run("all three headers together", func(t *testing.T) {
		cfg := config.NewConfig()
		cfg.DispatchMode = config.DispatchModeSync
		cfg.SendFairnessHeader = true
		cfg.ModelGateways = map[string]config.ModelGatewayConfig{
			"m1": {
				URL:                "http://gw:8000",
				InferenceObjective: "batch-low-priority",
			},
		}
		s := &PlanFileSource{
			cfg:         cfg,
			sloDeadline: time.Now().Add(10 * time.Second),
			tenantID:    "tenant-xyz",
			logger:      logr.Discard(),
		}
		h := s.mergeHeaders(nil, "m1")
		if _, ok := h[sloTTFTMSHeader]; !ok {
			t.Fatal("SLO header missing")
		}
		if h[inferenceObjectiveHeader] != "batch-low-priority" {
			t.Fatalf("objective = %q, want %q", h[inferenceObjectiveHeader], "batch-low-priority")
		}
		if got := h["x-llm-d-inference-fairness-id"]; got != "tenant-xyz" {
			t.Fatalf("fairness = %q, want %q", got, "tenant-xyz")
		}
		if got, ok := h["x-gateway-inference-fairness-id"]; ok {
			t.Fatalf("deprecated fairness alias = %q, want absent", got)
		}
	})
}

func TestReadPlanEntries(t *testing.T) {
	t.Run("reads entries correctly", func(t *testing.T) {
		dir := t.TempDir()
		plansDir := filepath.Join(dir, "plans")
		want := []planEntry{
			{Offset: 0, Length: 100, PrefixHash: 42},
			{Offset: 100, Length: 200, PrefixHash: 99},
		}
		writePlanFile(t, plansDir, "test", want)

		got, err := readPlanEntries(filepath.Join(plansDir, "test.plan"))
		if err != nil {
			t.Fatalf("readPlanEntries: %v", err)
		}
		if len(got) != len(want) {
			t.Fatalf("len = %d, want %d", len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("entry %d: got %+v, want %+v", i, got[i], want[i])
			}
		}
	})

	t.Run("empty file", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "empty.plan")
		if err := os.WriteFile(path, nil, 0o644); err != nil {
			t.Fatal(err)
		}
		got, err := readPlanEntries(path)
		if err != nil {
			t.Fatalf("readPlanEntries: %v", err)
		}
		if len(got) != 0 {
			t.Fatalf("expected empty, got %d entries", len(got))
		}
	})

	t.Run("invalid size", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "bad.plan")
		if err := os.WriteFile(path, []byte("abc"), 0o644); err != nil {
			t.Fatal(err)
		}
		_, err := readPlanEntries(path)
		if err == nil {
			t.Fatal("expected error for invalid file size")
		}
	})

	t.Run("missing file", func(t *testing.T) {
		_, err := readPlanEntries("/nonexistent/path.plan")
		if err == nil {
			t.Fatal("expected error for missing file")
		}
	})
}

func TestPlanFileSource_Produce(t *testing.T) {
	dir := t.TempDir()

	requests := []batch_types.Request{
		{CustomID: "c-1", Method: "POST", URL: "/v1/chat/completions", Body: map[string]any{"model": "m1", "prompt": "hello"}},
		{CustomID: "c-2", Method: "POST", URL: "/v1/chat/completions", Body: map[string]any{"model": "m1", "prompt": "world"}},
	}

	inputPath := filepath.Join(dir, "input.jsonl")
	var entries []planEntry
	f, err := os.Create(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range requests {
		data, _ := json.Marshal(req)
		data = append(data, '\n')
		offset, _ := f.Seek(0, 1)
		entries = append(entries, planEntry{
			Offset: offset,
			Length: uint32(len(data)),
		})
		if _, err := f.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()

	plansDir := filepath.Join(dir, "plans")
	writePlanFile(t, plansDir, "m1", entries)

	inputFile, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer inputFile.Close()

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile: inputFile,
		PlansDir:  plansDir,
		ModelMap:  &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 2},
		Resolver:  resolver,
		Cfg:       config.NewConfig(),
		Logger:    logr.Discard(),
	})

	out := make(chan pipeline.RequestItem, 10)
	if err := source.Produce(context.Background(), out); err != nil {
		t.Fatalf("Produce error: %v", err)
	}

	var items []pipeline.RequestItem
	for item := range out {
		items = append(items, item)
	}

	if len(items) != 2 {
		t.Fatalf("produced %d items, want 2", len(items))
	}
	if items[0].CustomID != "c-1" {
		t.Errorf("item 0 CustomID = %q, want %q", items[0].CustomID, "c-1")
	}
	if items[1].CustomID != "c-2" {
		t.Errorf("item 1 CustomID = %q, want %q", items[1].CustomID, "c-2")
	}
	if items[0].ModelID != "m1" {
		t.Errorf("item 0 ModelID = %q, want %q", items[0].ModelID, "m1")
	}
	if items[0].RequestID == "" {
		t.Error("expected non-empty RequestID")
	}
}

func TestPlanFileSource_Produce_TenantScopedLookup(t *testing.T) {
	dir := t.TempDir()

	requests := []batch_types.Request{
		{CustomID: "c-1", Method: "POST", URL: "/v1/chat/completions", Body: map[string]any{"model": "m1", "prompt": "hello"}},
	}

	inputPath := filepath.Join(dir, "input.jsonl")
	var entries []planEntry
	f, err := os.Create(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range requests {
		data, _ := json.Marshal(req)
		data = append(data, '\n')
		offset, _ := f.Seek(0, 1)
		entries = append(entries, planEntry{
			Offset: offset,
			Length: uint32(len(data)),
		})
		if _, err := f.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()

	plansDir := filepath.Join(dir, "plans")
	writePlanFile(t, plansDir, "m1", entries)

	inputFile, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer inputFile.Close()

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	cfg := config.NewConfig()
	cfg.DispatchMode = config.DispatchModeSync
	cfg.RouteKeyMethod = config.RouteKeyMethodTenant
	cfg.TenantMetadataKey = "userid"
	cfg.ModelGateways = map[string]config.ModelGatewayConfig{
		"inferset-a/m1": {
			URL:                "http://gw-a:8000",
			InferenceObjective: "inferset-a-batch",
		},
	}

	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile: inputFile,
		PlansDir:  plansDir,
		ModelMap:  &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 1},
		Resolver:  resolver,
		Cfg:       cfg,
		TenantID:  "inferset-a",
		Logger:    logr.Discard(),
	})

	out := make(chan pipeline.RequestItem, 10)
	if err := source.Produce(context.Background(), out); err != nil {
		t.Fatalf("Produce error: %v", err)
	}

	var items []pipeline.RequestItem
	for item := range out {
		items = append(items, item)
	}

	if len(items) != 1 {
		t.Fatalf("produced %d items, want 1", len(items))
	}
	if items[0].ModelID != "inferset-a/m1" {
		t.Errorf("item 0 ModelID = %q, want tenant-scoped %q", items[0].ModelID, "inferset-a/m1")
	}
	// The body is forwarded verbatim: the runtime still sees the raw model name.
	if items[0].Body["model"] != "m1" {
		t.Errorf("item 0 body model = %v, want raw %q", items[0].Body["model"], "m1")
	}
	if items[0].Headers[inferenceObjectiveHeader] != "inferset-a-batch" {
		t.Errorf("objective header = %q, want %q", items[0].Headers[inferenceObjectiveHeader], "inferset-a-batch")
	}
	if got := items[0].Metadata["userid"]; got != "inferset-a" {
		t.Errorf("metadata userid = %q, want tenant %q", got, "inferset-a")
	}

	// With the default config (route_key_method empty), the same tenant must
	// not affect the lookup key — guards the backward-compatible behavior.
	cfgOff := config.NewConfig()
	cfgOff.DispatchMode = config.DispatchModeSync
	inputFile2, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer inputFile2.Close()
	sourceOff := NewPlanFileSource(PlanFileSourceConfig{
		InputFile: inputFile2,
		PlansDir:  plansDir,
		ModelMap:  &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 1},
		Resolver:  resolver,
		Cfg:       cfgOff,
		TenantID:  "inferset-a",
		Logger:    logr.Discard(),
	})
	outOff := make(chan pipeline.RequestItem, 10)
	if err := sourceOff.Produce(context.Background(), outOff); err != nil {
		t.Fatalf("Produce (route_key_method empty) error: %v", err)
	}
	for item := range outOff {
		if item.ModelID != "m1" {
			t.Errorf("route_key_method empty: ModelID = %q, want bare %q", item.ModelID, "m1")
		}
		// tenant_metadata_key is opt-in: the default config sends no metadata.
		if item.Metadata != nil {
			t.Errorf("tenant_metadata_key empty: Metadata = %v, want nil", item.Metadata)
		}
	}
}

func TestTenantMetadata(t *testing.T) {
	tests := []struct {
		name     string
		key      string
		tenantID string
		want     map[string]string
	}{
		{name: "key and tenant set", key: "userid", tenantID: "tenant-a", want: map[string]string{"userid": "tenant-a"}},
		// A gate with a custom attribute: the configured key is used, not "userid".
		{name: "custom key", key: "tenant_id", tenantID: "tenant-b", want: map[string]string{"tenant_id": "tenant-b"}},
		{name: "key empty disables", key: "", tenantID: "tenant-a", want: nil},
		{name: "job without tenant", key: "userid", tenantID: "", want: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := config.NewConfig()
			cfg.TenantMetadataKey = tt.key
			got := tenantMetadata(cfg, tt.tenantID)
			if len(got) != len(tt.want) || got[tt.key] != tt.want[tt.key] {
				t.Errorf("tenantMetadata(%q, %q) = %v, want %v", tt.key, tt.tenantID, got, tt.want)
			}
		})
	}
}

func TestPlanFileSource_ProduceFileDispatch(t *testing.T) {
	signedURL := signedGCSFileURL(time.Now().Add(time.Hour))
	tests := []struct {
		name               string
		endpoint           string
		file               string
		wantFile           any
		wantGCSURI         any
		wantProvider       string
		wantTenantMetadata bool
	}{
		{
			name:               "signed GCS URL is rewritten",
			endpoint:           "/v1/audio/transcriptions",
			file:               signedURL,
			wantGCSURI:         signedURL,
			wantProvider:       "whisper",
			wantTenantMetadata: true,
		},
		{
			name:               "prefixed signed GCS URL is rewritten",
			endpoint:           "/api/v1/audio/transcriptions",
			file:               signedURL,
			wantGCSURI:         signedURL,
			wantProvider:       "whisper",
			wantTenantMetadata: true,
		},
		{
			name:     "s3 file is unchanged",
			endpoint: "/v1/audio/transcriptions",
			file:     "s3://media/call.wav",
			wantFile: "s3://media/call.wav",
		},
		{
			name:     "non-audio file is unchanged",
			endpoint: "/v1/chat/completions",
			file:     "https://example.com/not-audio.wav",
			wantFile: "https://example.com/not-audio.wav",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			request := fmt.Sprintf(
				`{"custom_id":"audio-1","method":"POST","url":%q,"body":{"model":"whisper","file":%q,"language":"en"}}`+"\n",
				tt.endpoint,
				tt.file,
			)
			inputPath := filepath.Join(dir, "input.jsonl")
			if err := os.WriteFile(inputPath, []byte(request), 0o600); err != nil {
				t.Fatal(err)
			}
			writePlanFile(t, filepath.Join(dir, "plans"), "whisper", []planEntry{
				{Offset: 0, Length: uint32(len(request))},
			})

			inputFile, err := os.Open(inputPath)
			if err != nil {
				t.Fatal(err)
			}
			defer inputFile.Close()

			cfg := config.NewConfig()
			cfg.DispatchMode = config.DispatchModeAsync
			cfg.TenantMetadataKey = "userid"
			cfg.AsyncDispatchConfig.Models = map[string]config.AsyncModelConfig{
				"whisper": {InferencePoolName: "whisper-pool", Provider: "whisper"},
			}

			source := NewPlanFileSource(PlanFileSourceConfig{
				InputFile: inputFile,
				PlansDir:  filepath.Join(dir, "plans"),
				ModelMap:  &modelMapFile{SafeToModel: map[string]string{"whisper": "whisper"}, LineCount: 1},
				Cfg:       cfg,
				TenantID:  "tenant-a",
				Logger:    logr.Discard(),
			})

			out := make(chan pipeline.RequestItem, 1)
			if err := source.Produce(context.Background(), out); err != nil {
				t.Fatalf("Produce error: %v", err)
			}
			item, ok := <-out
			if !ok {
				t.Fatal("no request produced")
			}
			if got := item.Body["file"]; got != tt.wantFile {
				t.Fatalf("body file = %v, want %v", got, tt.wantFile)
			}
			if got := item.Body["gcs_uri"]; got != tt.wantGCSURI {
				t.Fatalf("body gcs_uri = %v, want %v", got, tt.wantGCSURI)
			}
			if got := item.Metadata["provider"]; got != tt.wantProvider {
				t.Fatalf("metadata provider = %q, want %q", got, tt.wantProvider)
			}
			if tt.wantTenantMetadata {
				if got := item.Metadata["userid"]; got != "tenant-a" {
					t.Fatalf("metadata userid = %q, want %q", got, "tenant-a")
				}
			}
		})
	}
}

func TestPlanFileSource_Produce_MultipleModels(t *testing.T) {
	dir := t.TempDir()

	requests := []batch_types.Request{
		{CustomID: "a", Method: "POST", URL: "/v1/chat/completions", Body: map[string]any{"model": "m1"}},
		{CustomID: "b", Method: "POST", URL: "/v1/chat/completions", Body: map[string]any{"model": "m2"}},
		{CustomID: "c", Method: "POST", URL: "/v1/chat/completions", Body: map[string]any{"model": "m1"}},
	}

	inputPath := filepath.Join(dir, "input.jsonl")
	f, err := os.Create(inputPath)
	if err != nil {
		t.Fatal(err)
	}

	type lineInfo struct {
		offset int64
		length uint32
		model  string
	}
	var lines []lineInfo
	for _, req := range requests {
		data, _ := json.Marshal(req)
		data = append(data, '\n')
		offset, _ := f.Seek(0, 1)
		model := req.Body["model"].(string)
		lines = append(lines, lineInfo{offset: offset, length: uint32(len(data)), model: model})
		if _, err := f.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()

	plansDir := filepath.Join(dir, "plans")

	var m1Entries, m2Entries []planEntry
	for _, l := range lines {
		entry := planEntry{Offset: l.offset, Length: l.length}
		switch l.model {
		case "m1":
			m1Entries = append(m1Entries, entry)
		case "m2":
			m2Entries = append(m2Entries, entry)
		}
	}
	writePlanFile(t, plansDir, "m1", m1Entries)
	writePlanFile(t, plansDir, "m2", m2Entries)

	inputFile, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer inputFile.Close()

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile: inputFile,
		PlansDir:  plansDir,
		ModelMap: &modelMapFile{
			SafeToModel: map[string]string{"m1": "m1", "m2": "m2"},
			LineCount:   3,
		},
		Resolver: resolver,
		Cfg:      config.NewConfig(),
		Logger:   logr.Discard(),
	})

	out := make(chan pipeline.RequestItem, 10)
	if err := source.Produce(context.Background(), out); err != nil {
		t.Fatalf("Produce error: %v", err)
	}

	var items []pipeline.RequestItem
	for item := range out {
		items = append(items, item)
	}

	if len(items) != 3 {
		t.Fatalf("produced %d items, want 3", len(items))
	}

	seenCustomIDs := make(map[string]bool)
	for _, item := range items {
		seenCustomIDs[item.CustomID] = true
	}
	for _, want := range []string{"a", "b", "c"} {
		if !seenCustomIDs[want] {
			t.Errorf("missing custom_id %q", want)
		}
	}
}

func TestPlanFileSource_Produce_MalformedLine(t *testing.T) {
	dir := t.TempDir()

	// One valid line, one malformed line
	validReq := `{"custom_id":"c-1","method":"POST","url":"/v1/chat/completions","body":{"model":"m1"}}` + "\n"
	badLine := `{not valid json}` + "\n"

	inputPath := filepath.Join(dir, "input.jsonl")
	f, err := os.Create(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	var entries []planEntry

	// Write valid line
	offset, _ := f.Seek(0, 1)
	if _, err := f.WriteString(validReq); err != nil {
		t.Fatal(err)
	}
	entries = append(entries, planEntry{Offset: offset, Length: uint32(len(validReq))})

	// Write malformed line
	offset, _ = f.Seek(0, 1)
	if _, err := f.WriteString(badLine); err != nil {
		t.Fatal(err)
	}
	entries = append(entries, planEntry{Offset: offset, Length: uint32(len(badLine))})
	f.Close()

	plansDir := filepath.Join(dir, "plans")
	writePlanFile(t, plansDir, "m1", entries)

	inputFile, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer inputFile.Close()

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile: inputFile,
		PlansDir:  plansDir,
		ModelMap:  &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 2},
		Resolver:  resolver,
		Cfg:       config.NewConfig(),
		Logger:    logr.Discard(),
	})

	out := make(chan pipeline.RequestItem, 10)
	if err := source.Produce(context.Background(), out); err != nil {
		t.Fatalf("Produce error: %v", err)
	}

	var items []pipeline.RequestItem
	for item := range out {
		items = append(items, item)
	}

	// Both lines must be produced — malformed one with ParseError set
	if len(items) != 2 {
		t.Fatalf("produced %d items, want 2 (valid + parse error)", len(items))
	}

	var valid, parseErr int
	for _, item := range items {
		if item.ParseError != nil {
			parseErr++
			if item.ParseError.Code != "parse_error" {
				t.Errorf("ParseError.Code = %q, want %q", item.ParseError.Code, "parse_error")
			}
			if item.RequestID == "" {
				t.Error("parse error item should have a RequestID")
			}
		} else {
			valid++
			if item.CustomID != "c-1" {
				t.Errorf("valid item CustomID = %q, want %q", item.CustomID, "c-1")
			}
		}
	}
	if valid != 1 || parseErr != 1 {
		t.Fatalf("valid=%d parseErr=%d, want valid=1 parseErr=1", valid, parseErr)
	}
}

func TestPlanFileSource_Produce_BadPlanFile(t *testing.T) {
	dir := t.TempDir()

	inputPath := filepath.Join(dir, "input.jsonl")
	if err := os.WriteFile(inputPath, []byte(`{"custom_id":"c-1"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	inputFile, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer inputFile.Close()

	plansDir := filepath.Join(dir, "plans")
	if err := os.MkdirAll(plansDir, 0o755); err != nil {
		t.Fatal(err)
	}

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile: inputFile,
		PlansDir:  plansDir,
		ModelMap:  &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 1},
		Resolver:  resolver,
		Cfg:       config.NewConfig(),
		Logger:    logr.Discard(),
	})

	out := make(chan pipeline.RequestItem, 10)
	err = source.Produce(context.Background(), out)
	if err == nil {
		t.Fatal("expected error for missing plan file")
	}
}

// TestPlanFileSource_Produce_CancellationProducesAllEntries verifies that when
// the context is cancelled mid-produce, ALL plan entries still reach the output
// channel with their original custom_id so the dispatcher can drain them as
// cancelled without losing OpenAI request identity. If entries are dropped or
// get synthetic custom_ids, completed + failed may match total while clients
// cannot match error-file rows to their input.
func TestPlanFileSource_Produce_CancellationProducesAllEntries(t *testing.T) {
	const totalRequests = 10
	dir := t.TempDir()

	var requests []batch_types.Request
	for i := range totalRequests {
		requests = append(requests, batch_types.Request{
			CustomID: fmt.Sprintf("c-%d", i),
			Method:   "POST",
			URL:      "/v1/chat/completions",
			Body:     map[string]any{"model": "m1", "prompt": fmt.Sprintf("q%d", i)},
		})
	}

	inputPath := filepath.Join(dir, "input.jsonl")
	var entries []planEntry
	f, err := os.Create(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, req := range requests {
		data, _ := json.Marshal(req)
		data = append(data, '\n')
		offset, _ := f.Seek(0, 1)
		entries = append(entries, planEntry{Offset: offset, Length: uint32(len(data))})
		if _, err := f.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	f.Close()

	plansDir := filepath.Join(dir, "plans")
	writePlanFile(t, plansDir, "m1", entries)

	inputFile, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	defer inputFile.Close()

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	// Cancel before Produce; identity must still come from the input lines.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile: inputFile,
		PlansDir:  plansDir,
		ModelMap:  &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: int64(totalRequests)},
		Resolver:  resolver,
		Cfg:       config.NewConfig(),
		Logger:    logr.Discard(),
	})

	out := make(chan pipeline.RequestItem, totalRequests+1)
	_ = source.Produce(ctx, out)

	seen := make(map[string]bool, totalRequests)
	for item := range out {
		if item.CustomID == item.RequestID {
			t.Errorf("custom_id %q equals request_id: cancel path must keep original input custom_id", item.CustomID)
		}
		if seen[item.CustomID] {
			t.Errorf("duplicate custom_id %q", item.CustomID)
		}
		seen[item.CustomID] = true
	}

	if len(seen) != totalRequests {
		t.Fatalf("produced %d unique custom_ids, want %d", len(seen), totalRequests)
	}
	for i := range totalRequests {
		want := fmt.Sprintf("c-%d", i)
		if !seen[want] {
			t.Errorf("missing custom_id %q after cancelled Produce", want)
		}
	}
}

// writeThreeRequestPlan writes an input file and plan with three requests
// and returns the open input file plus the stable request IDs.
func writeThreeRequestPlan(t *testing.T, batchID string) (*os.File, string, []string) {
	t.Helper()
	return writeRequestPlan(t, batchID, "a", "b", "c")
}

// writeRequestPlan is writeThreeRequestPlan with one request per prompt,
// numbered c-1, c-2 and so on.
func writeRequestPlan(t *testing.T, batchID string, prompts ...string) (*os.File, string, []string) {
	t.Helper()
	dir := t.TempDir()
	inputPath := filepath.Join(dir, "input.jsonl")
	var entries []planEntry
	var ids []string
	f, err := os.Create(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	for i, prompt := range prompts {
		customID := fmt.Sprintf("c-%d", i+1)
		ids = append(ids, stableBatchRequestID(batchID, customID))
		data, _ := json.Marshal(batch_types.Request{
			CustomID: customID, Method: "POST", URL: "/v1/chat/completions",
			Body: map[string]any{"model": "m1", "prompt": prompt},
		})
		data = append(data, '\n')
		offset, _ := f.Seek(0, 1)
		entries = append(entries, planEntry{Offset: offset, Length: uint32(len(data))})
		if _, err := f.Write(data); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	writePlanFile(t, filepath.Join(dir, "plans"), "m1", entries)
	inputFile, err := os.Open(inputPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inputFile.Close() })
	return inputFile, dir, ids
}

// TestPlanFileSource_Produce_RecoversInFlightEntries pins the takeover
// contract: an in-flight entry is pre-stored into the pending set
// immediately — so its stranded delivery routes to this job — while its
// re-submission waits out the recovery window, and only entries with no
// delivery by then fall back to submission.
func TestPlanFileSource_Produce_RecoversInFlightEntries(t *testing.T) {
	const batchID = "batch-recover"
	inputFile, dir, ids := writeThreeRequestPlan(t, batchID)

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	const window = 400 * time.Millisecond
	start := time.Now()
	sloDeadline := start.Add(time.Hour)
	preStored := make(chan pipeline.RequestItem, 1)
	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile:      inputFile,
		PlansDir:       filepath.Join(dir, "plans"),
		ModelMap:       &modelMapFile{SafeToModel: map[string]string{"m1": "org/m1"}, LineCount: 3},
		Resolver:       resolver,
		Cfg:            config.NewConfig(),
		SLODeadline:    sloDeadline,
		BatchID:        batchID,
		Recover:        map[string]struct{}{ids[2]: {}},
		RecoveryWindow: window,
		PreStore:       func(item pipeline.RequestItem) { preStored <- item },
		Logger:         logr.Discard(),
	})

	// The recovering entry is pre-stored before Produce — and before the
	// recovery broadcasters start claiming — so its delivery routes to this
	// job from the start.
	if err := source.PreStoreRecovering(); err != nil {
		t.Fatalf("PreStoreRecovering: %v", err)
	}
	select {
	case item := <-preStored:
		if item.CustomID != "c-3" || item.RequestID != ids[2] {
			t.Fatalf("pre-stored = %q/%q, want c-3/%s", item.CustomID, item.RequestID, ids[2])
		}
	default:
		t.Fatal("recovering entry was not pre-stored")
	}

	out := make(chan pipeline.RequestItem)
	done := make(chan error, 1)
	go func() { done <- source.Produce(context.Background(), out) }()

	// The two fresh entries stream immediately.
	for i := range 2 {
		select {
		case item := <-out:
			if item.CustomID != fmt.Sprintf("c-%d", i+1) {
				t.Fatalf("fresh item %d = %q", i, item.CustomID)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("fresh entry %d was not produced promptly", i)
		}
	}

	// The recovering entry is not submitted before the window elapses.
	select {
	case item := <-out:
		t.Fatalf("recovering entry %q submitted before the recovery window elapsed", item.CustomID)
	case <-time.After(100 * time.Millisecond):
	}

	// After the window the unrecovered entry falls back to submission.
	select {
	case item := <-out:
		if item.CustomID != "c-3" || item.ModelID != "org/m1" || item.Body["prompt"] != "c" {
			t.Fatalf("deferred item = %+v, want c-3 for org/m1 with prompt c", item)
		}
		// The entry is read when it leaves the window, so its SLO header is the
		// time left by then.
		budget, err := strconv.ParseInt(item.Headers[sloTTFTMSCurrentHeader], 10, 64)
		if err != nil {
			t.Fatalf("deferred item SLO header: %v", err)
		}
		if limit := sloDeadline.Sub(start.Add(window)).Milliseconds(); budget > limit {
			t.Fatalf("deferred item SLO header = %d ms, want at most the %d ms left after the window", budget, limit)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("recovering entry was not submitted after the recovery window")
	}
	if err := <-done; err != nil {
		t.Fatalf("Produce: %v", err)
	}
}

// TestPlanFileSource_Produce_RecoveryWindowSLOBypass verifies that when the
// remaining SLO budget cannot cover the recovery window plus a fallback
// execution reserve, the source skips the wait and submits the held entries
// immediately — with real time left to run — instead of consuming the SLO
// down to the deadline and turning the fallback into an expiry error.
func TestPlanFileSource_Produce_RecoveryWindowSLOBypass(t *testing.T) {
	const batchID = "batch-slo"
	inputFile, dir, ids := writeThreeRequestPlan(t, batchID)

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	sloDeadline := time.Now().Add(30 * time.Second)
	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile:      inputFile,
		PlansDir:       filepath.Join(dir, "plans"),
		ModelMap:       &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 3},
		Resolver:       resolver,
		Cfg:            config.NewConfig(),
		BatchID:        batchID,
		SLODeadline:    sloDeadline,
		Recover:        map[string]struct{}{ids[2]: {}},
		RecoveryWindow: 5 * time.Minute, // far longer than the remaining SLO
		PreStore:       func(pipeline.RequestItem) {},
		Logger:         logr.Discard(),
	})

	// The real job path runs Produce under a context that expires at the SLO
	// deadline; the old cap-at-deadline wait emitted the fallback right as
	// this context died.
	ctx, cancel := context.WithDeadline(context.Background(), sloDeadline)
	defer cancel()
	out := make(chan pipeline.RequestItem)
	done := make(chan error, 1)
	go func() { done <- source.Produce(ctx, out) }()

	deadline := time.Now().Add(2 * time.Second)
	for range 3 {
		select {
		case <-out:
		case <-time.After(time.Until(deadline)):
			t.Fatal("held entries were not submitted promptly; the recovery window consumed the SLO budget")
		}
	}
	if remaining := time.Until(sloDeadline); remaining < 20*time.Second {
		t.Fatalf("submissions consumed the SLO budget: only %v left of 30s", remaining)
	}
	if err := <-done; err != nil {
		t.Fatalf("Produce: %v", err)
	}
}

// TestPlanFileSource_Produce_RecoveryWindowEarlyExit pins the happy-path
// cost model: when the stranded delivery of every held entry is received and
// checkpointed during the window (its pending-set entry resolves), the
// source exits the window early instead of idling out the full duration, and
// it neither reads nor submits the entry again.
func TestPlanFileSource_Produce_RecoveryWindowEarlyExit(t *testing.T) {
	const batchID = "batch-early-exit"
	inputFile, dir, ids := writeThreeRequestPlan(t, batchID)

	client := &mockInferenceClient{}
	resolver := inference.NewSingleClientResolver(client)
	defer func() { _ = resolver.Close() }()

	pending := pipeline.NewPendingRequests(3)
	source := NewPlanFileSource(PlanFileSourceConfig{
		InputFile:      inputFile,
		PlansDir:       filepath.Join(dir, "plans"),
		ModelMap:       &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 3},
		Resolver:       resolver,
		Cfg:            config.NewConfig(),
		BatchID:        batchID,
		Recover:        map[string]struct{}{ids[2]: {}},
		RecoveryWindow: 30 * time.Second,
		PreStore:       pending.Store,
		StillPending:   pending.Has,
		Logger:         logr.Discard(),
	})
	if err := source.PreStoreRecovering(); err != nil {
		t.Fatalf("PreStoreRecovering: %v", err)
	}
	if !pending.Has(ids[2]) {
		t.Fatal("recovering entry not pre-stored into the pending set")
	}

	out := make(chan pipeline.RequestItem)
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- source.Produce(context.Background(), out) }()

	// The two fresh entries stream immediately.
	for range 2 {
		select {
		case <-out:
		case <-time.After(2 * time.Second):
			t.Fatal("fresh entries were not produced promptly")
		}
	}

	// The recovering entry is pre-stored; its stranded delivery arrives and
	// is checkpointed, resolving it out of the pending set.
	select {
	case item := <-out:
		t.Fatalf("recovering entry %q submitted before recovery concluded", item.CustomID)
	case <-time.After(100 * time.Millisecond):
	}
	if !pending.Resolve(&pipeline.ResultItem{RequestID: ids[2]}) {
		t.Fatal("expected the pre-stored request to resolve")
	}
	if err := inputFile.Close(); err != nil {
		t.Fatal(err)
	}

	// The window exits early: the source finishes well within the configured
	// 30s window, and the closed input file does not matter to it.
	select {
	case item, ok := <-out:
		if ok {
			t.Fatalf("checkpointed entry %q was submitted again", item.CustomID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("recovery window did not exit early after every held entry resolved")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("early exit took %v, want well under the 30s window", elapsed)
	}
	if err := <-done; err != nil {
		t.Fatalf("Produce: %v", err)
	}
}

// TestPlanFileSource_Produce_RecoveryWindowHeldEntries covers held entries
// leaving the recovery window. The source keeps only their position in the
// input file and reads the ones still without a result again as they leave, so
// a cancelled batch must still produce each of them with its own custom_id for
// the drain, and a failed read must stop the source.
func TestPlanFileSource_Produce_RecoveryWindowHeldEntries(t *testing.T) {
	const batchID = "batch-held"
	tests := []struct {
		name string
		// inWindow runs once while the entries are held.
		inWindow      func(cancel context.CancelFunc, inputFile *os.File, pending *pipeline.PendingRequests)
		wantCustomIDs []string
		wantErr       error
	}{
		{
			name: "one result recovered",
			inWindow: func(_ context.CancelFunc, _ *os.File, pending *pipeline.PendingRequests) {
				pending.Resolve(&pipeline.ResultItem{RequestID: stableBatchRequestID(batchID, "c-2")})
			},
			wantCustomIDs: []string{"c-1", "c-3"},
		},
		{
			name: "cancelled",
			inWindow: func(cancel context.CancelFunc, _ *os.File, _ *pipeline.PendingRequests) {
				cancel()
			},
			wantCustomIDs: []string{"c-1", "c-2", "c-3"},
		},
		{
			name: "input file unreadable",
			inWindow: func(_ context.CancelFunc, inputFile *os.File, _ *pipeline.PendingRequests) {
				_ = inputFile.Close()
			},
			wantErr: errRequestInputRead,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				inputFile, dir, ids := writeThreeRequestPlan(t, batchID)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				pending := pipeline.NewPendingRequests(3)
				enterWindow := sync.OnceFunc(func() { tt.inWindow(cancel, inputFile, pending) })

				source := NewPlanFileSource(PlanFileSourceConfig{
					InputFile:      inputFile,
					PlansDir:       filepath.Join(dir, "plans"),
					ModelMap:       &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 3},
					Cfg:            config.NewConfig(),
					BatchID:        batchID,
					Recover:        map[string]struct{}{ids[0]: {}, ids[1]: {}, ids[2]: {}},
					RecoveryWindow: 5 * time.Minute,
					PreStore:       pending.Store,
					StillPending: func(requestID string) bool {
						enterWindow()
						return pending.Has(requestID)
					},
					Logger: logr.Discard(),
				})
				if err := source.PreStoreRecovering(); err != nil {
					t.Fatalf("PreStoreRecovering: %v", err)
				}

				out := make(chan pipeline.RequestItem, len(ids))
				if err := source.Produce(ctx, out); !errors.Is(err, tt.wantErr) {
					t.Fatalf("Produce error = %v, want %v", err, tt.wantErr)
				}
				var got []string
				for item := range out {
					got = append(got, item.CustomID)
				}
				if !slices.Equal(got, tt.wantCustomIDs) {
					t.Fatalf("produced custom_ids = %v, want %v", got, tt.wantCustomIDs)
				}
			})
		})
	}
}

// TestPlanFileSource_Produce_RecoveryWindowKeepsNoBodies guards the memory
// bound of a resumed batch. All of its requests can be held at once, so the
// source must not keep their bodies during the window.
func TestPlanFileSource_Produce_RecoveryWindowKeepsNoBodies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const batchID, promptBytes = "batch-held-memory", 4 << 20
		prompt := strings.Repeat("a", promptBytes)
		inputFile, dir, ids := writeRequestPlan(t, batchID, prompt, prompt, prompt)
		heap := func() int64 {
			var m runtime.MemStats
			runtime.GC()
			runtime.GC() // a sync.Pool keeps its buffers through the first one
			runtime.ReadMemStats(&m)
			return int64(m.HeapAlloc)
		}

		var held int64
		source := NewPlanFileSource(PlanFileSourceConfig{
			InputFile:      inputFile,
			PlansDir:       filepath.Join(dir, "plans"),
			ModelMap:       &modelMapFile{SafeToModel: map[string]string{"m1": "m1"}, LineCount: 3},
			Cfg:            config.NewConfig(),
			BatchID:        batchID,
			Recover:        map[string]struct{}{ids[0]: {}, ids[1]: {}, ids[2]: {}},
			RecoveryWindow: 5 * time.Minute,
			StillPending: func(string) bool {
				if held == 0 {
					held = heap()
				}
				return false
			},
			Logger: logr.Discard(),
		})
		before := heap()
		if err := source.Produce(t.Context(), make(chan pipeline.RequestItem, len(ids))); err != nil {
			t.Fatalf("Produce: %v", err)
		}
		if grown := held - before; grown > promptBytes {
			t.Fatalf("heap grew by %d bytes while three %d-byte prompts were held, want less than one of them", grown, promptBytes)
		}
	})
}
