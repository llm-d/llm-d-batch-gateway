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

package semaphore

import (
	"encoding/json"
	"os"
	"testing"

	"github.com/go-logr/logr"
)

func TestDirectDispatchParity(t *testing.T) {
	raw, err := os.ReadFile("../../../rust/crates/batch-gateway-worker/testdata/direct-dispatch.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors struct {
		AIMD []struct {
			Capacity *bool `json:"capacity"`
			Limit    int   `json:"limit"`
		} `json:"aimd"`
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	controller := NewAIMDController(AIMDConfig{MinLimit: 5, MaxLimit: 10, BackoffFactor: 0.5, AdditiveIncrease: 1}, 10, func(int) {}, logr.Discard())
	for i, step := range vectors.AIMD {
		if step.Capacity != nil {
			if *step.Capacity {
				controller.RecordRateLimit("capacity")
			} else {
				controller.RecordSuccess()
			}
		}
		if controller.Limit() != step.Limit {
			t.Fatalf("step %d: got %d want %d", i, controller.Limit(), step.Limit)
		}
	}
}
