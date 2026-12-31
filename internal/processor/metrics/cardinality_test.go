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

package metrics

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
	"github.com/prometheus/client_golang/prometheus"
)

func recordModelMetrics(model string) {
	RecordRequestError(model)
	IncModelInflightRequests(model)
	RecordModelRequestExecutionDuration(time.Second, model)
	RecordTokenUsage(1, 1, model)
	DecModelInflightRequests(model)
}

func assertModelMetrics(t *testing.T, reg *prometheus.Registry, series int, model string, count int) {
	t.Helper()
	families := collectFamilies(t, reg)
	for _, name := range []string{
		"request_errors_by_model_total",
		"model_inflight_requests",
		"model_request_execution_duration_seconds",
		"batch_request_prompt_tokens_total",
		"batch_request_generation_tokens_total",
	} {
		mf := families[name]
		if mf == nil || len(mf.Metric) != series {
			t.Fatalf("%s: got %d model series, want %d", name, len(mf.GetMetric()), series)
		}
		labels := map[string]string{"model": model}
		switch name {
		case "model_inflight_requests":
			for _, m := range mf.Metric {
				if v := m.GetGauge().GetValue(); v != 0 {
					t.Errorf("%s{%v}=%v, want 0", name, m.Label, v)
				}
			}
		case "model_request_execution_duration_seconds":
			if got := histogramSampleCount(mf, labels); got != uint64(count) {
				t.Errorf("%s{%s} count=%d, want %d", name, model, got, count)
			}
		default:
			if got := counterWithLabels(mf, labels); got != float64(count) {
				t.Errorf("%s{%s}=%v, want %d", name, model, got, count)
			}
		}
	}
}

func TestModelLabelStaysBounded(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		t.Run(fmt.Sprintf("concurrent=%t", concurrent), func(t *testing.T) {
			withIsolatedPromRegistry(t, func(reg *prometheus.Registry) {
				if err := InitMetrics(*config.NewConfig()); err != nil {
					t.Fatalf("InitMetrics: %v", err)
				}
				const requests = 10000
				record := func(i int) {
					model := fmt.Sprintf("%0246d", i)
					recordModelMetrics(model)
					// Repeated values must retain their mapping after the cap is reached.
					recordModelMetrics(model)
				}
				if concurrent {
					var wg sync.WaitGroup
					for worker := 0; worker < 10; worker++ {
						wg.Add(1)
						go func() {
							defer wg.Done()
							for i := worker; i < requests; i += 10 {
								record(i)
							}
						}()
					}
					wg.Wait()
				} else {
					for i := 0; i < requests; i++ {
						record(i)
					}
				}
				assertModelMetrics(t, reg, maxModelLabelValues+1, modelLabelOverflow, 2*(requests-maxModelLabelValues))
			})
		})
	}
}

func TestBoundedModelLabel(t *testing.T) {
	t.Run("pinned configured models", func(t *testing.T) {
		withIsolatedPromRegistry(t, func(reg *prometheus.Registry) {
			cfg := *config.NewConfig()
			cfg.ModelGateways = map[string]config.ModelGatewayConfig{"sync-model": {}}
			cfg.AsyncDispatchConfig.Models = map[string]config.AsyncModelConfig{"async-model": {}}
			if err := InitMetrics(cfg); err != nil {
				t.Fatalf("InitMetrics: %v", err)
			}
			for i := 0; i < maxModelLabelValues+10; i++ {
				recordModelMetrics(fmt.Sprintf("unknown-%d", i))
			}
			for _, model := range []string{"sync-model", "async-model"} {
				recordModelMetrics(model)
			}
			for _, model := range []string{"sync-model", "async-model"} {
				assertModelMetrics(t, reg, maxModelLabelValues+3, model, 1)
			}
		})
	})

	t.Run("length and UTF-8", func(t *testing.T) {
		withIsolatedPromRegistry(t, func(reg *prometheus.Registry) {
			if err := InitMetrics(*config.NewConfig()); err != nil {
				t.Fatalf("InitMetrics: %v", err)
			}
			cases := []struct {
				name  string
				value string
				want  string
			}{
				{name: "empty", value: "", want: ""},
				{name: "maximum length", value: strings.Repeat("a", maxModelLabelLength), want: strings.Repeat("a", maxModelLabelLength)},
				{name: "too long", value: strings.Repeat("a", maxModelLabelLength+1), want: modelLabelOverflow},
				{name: "multibyte too long", value: strings.Repeat("é", maxModelLabelLength), want: modelLabelOverflow},
				{name: "invalid UTF-8", value: string([]byte{0xff}), want: modelLabelOverflow},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					if got := boundModelLabel(tc.value); got != tc.want {
						t.Fatalf("boundModelLabel=%q, want %q", got, tc.want)
					}
					recordModelMetrics(tc.value)
				})
			}
			assertModelMetrics(t, reg, 3, modelLabelOverflow, 3)
		})
	})
}

func TestBoundedLabel(t *testing.T) {
	b := newBoundedLabel(1)
	b.pin("")
	b.pin(strings.Repeat("a", maxModelLabelLength+1))
	b.pin(string([]byte{0xff}))
	if len(b.pinned) != 0 {
		t.Fatal("invalid labels were pinned")
	}
	if got := b.bound("first"); got != "first" {
		t.Fatalf("bound(first)=%q", got)
	}
	b.pin("first")
	if got := b.bound("second"); got != "second" {
		t.Fatalf("pin did not free the dynamic slot: %q", got)
	}
	for _, tc := range []struct {
		name string
		want string
	}{
		{name: "first", want: "first"},
		{name: "second", want: "second"},
		{name: "third", want: modelLabelOverflow},
		{name: "", want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := b.bound(tc.name); got != tc.want {
				t.Fatalf("bound(%q)=%q, want %q", tc.name, got, tc.want)
			}
		})
	}
}
