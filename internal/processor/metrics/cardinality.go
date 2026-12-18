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
	"sync"
	"sync/atomic"
	"unicode/utf8"
)

const (
	maxModelLabelValues = 1000
	modelLabelOverflow  = "other"
	maxModelLabelLength = 256
)

// boundedLabel retains admitted values so paired gauge updates use the same label.
// Configured values must be pinned before recording metrics.
type boundedLabel struct {
	mu     sync.RWMutex
	seen   map[string]struct{}
	pinned map[string]struct{}
	limit  int
}

func newBoundedLabel(limit int) *boundedLabel {
	return &boundedLabel{
		seen:   make(map[string]struct{}),
		pinned: make(map[string]struct{}),
		limit:  limit,
	}
}

func (b *boundedLabel) pin(v string) {
	if v == "" || len(v) > maxModelLabelLength || !utf8.ValidString(v) {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pinned[v] = struct{}{}
	delete(b.seen, v)
}

func (b *boundedLabel) bound(v string) string {
	if v == "" {
		return ""
	}
	if len(v) > maxModelLabelLength || !utf8.ValidString(v) {
		return modelLabelOverflow
	}
	b.mu.RLock()
	_, pinned := b.pinned[v]
	_, seen := b.seen[v]
	full := len(b.seen) >= b.limit
	b.mu.RUnlock()
	if pinned || seen {
		return v
	}
	if full {
		return modelLabelOverflow
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	if _, ok := b.pinned[v]; ok {
		return v
	}
	if _, ok := b.seen[v]; ok {
		return v
	}
	if len(b.seen) >= b.limit {
		return modelLabelOverflow
	}
	b.seen[v] = struct{}{}
	return v
}

var modelLabelLimiter = func() *atomic.Pointer[boundedLabel] {
	limiter := new(atomic.Pointer[boundedLabel])
	limiter.Store(newBoundedLabel(maxModelLabelValues))
	return limiter
}()

func boundModelLabel(model string) string {
	return modelLabelLimiter.Load().bound(model)
}
