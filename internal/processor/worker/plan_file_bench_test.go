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

package worker

import (
	"fmt"
	"path/filepath"
	"testing"
)

// BenchmarkPlanFile writes and reads the plan file of one model with as many
// requests as an OpenAI batch input file may hold.
func BenchmarkPlanFile(b *testing.B) {
	const n = 50_000
	entries := make([]planEntry, n)
	for i := range entries {
		entries[i] = planEntry{Offset: int64(i) * 100, Length: 100, PrefixHash: uint32(i * 7919 % n)}
	}

	b.Run(fmt.Sprintf("finalize_%d", n), func(b *testing.B) {
		root := b.TempDir()
		acc := newPlanAccumulator(root)
		b.ReportAllocs()
		for b.Loop() {
			acc.entries["m"] = append(acc.entries["m"][:0], entries...)
			if err := acc.Finalize([]string{"m"}); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run(fmt.Sprintf("read_%d", n), func(b *testing.B) {
		root := b.TempDir()
		acc := newPlanAccumulator(root)
		acc.entries["m"] = append([]planEntry(nil), entries...)
		if err := acc.Finalize([]string{"m"}); err != nil {
			b.Fatal(err)
		}
		path := filepath.Join(root, "plans", "m.plan")
		b.ReportAllocs()
		for b.Loop() {
			got, err := readPlanEntries(path)
			if err != nil {
				b.Fatal(err)
			}
			if len(got) != n {
				b.Fatalf("read %d entries, want %d", len(got), n)
			}
		}
	})
}
