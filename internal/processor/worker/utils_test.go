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
	"encoding/json"
	"strings"
	"testing"
)

func TestJSONStringPrefix(t *testing.T) {
	tests := []struct {
		name   string
		data   []byte
		prefix string
		want   bool
	}{
		{name: "plain prefix", data: []byte(`"https://example.com"`), prefix: "https://", want: true},
		{name: "escaped slash prefix", data: []byte(`"https:\/\/example.com"`), prefix: "https://", want: true},
		{name: "escaped unicode prefix", data: []byte(`"\u0068ttps://example.com"`), prefix: "https://", want: true},
		{name: "different prefix", data: []byte(`"http://example.com"`), prefix: "https://", want: false},
		{name: "not a string", data: []byte(`42`), prefix: "https://", want: false},
		{name: "empty token", data: []byte(`""`), prefix: "https://", want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := jsonStringPrefix(tt.data, tt.prefix); got != tt.want {
				t.Fatalf("jsonStringPrefix() = %t, want %t", got, tt.want)
			}
		})
	}
}

func TestDecodeJSONStringByte(t *testing.T) {
	tests := []struct {
		name      string
		data      []byte
		wantByte  byte
		wantWidth int
		wantOK    bool
	}{
		{name: "plain byte", data: []byte(`h...`), wantByte: 'h', wantWidth: 1, wantOK: true},
		{name: "escaped slash", data: []byte(`\/...`), wantByte: '/', wantWidth: 2, wantOK: true},
		{name: "escaped quote", data: []byte(`\"...`), wantByte: '"', wantWidth: 2, wantOK: true},
		{name: "ascii unicode escape", data: []byte(`\u0068...`), wantByte: 'h', wantWidth: 6, wantOK: true},
		{name: "non-ascii unicode escape", data: []byte(`\u00e9...`), wantOK: false},
		{name: "closing quote", data: []byte(`"...`), wantOK: false},
		{name: "unknown escape", data: []byte(`\x...`), wantOK: false},
		{name: "incomplete unicode escape", data: []byte(`\u00`), wantOK: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotByte, gotWidth, gotOK := decodeJSONStringByte(tt.data)
			if gotByte != tt.wantByte || gotWidth != tt.wantWidth || gotOK != tt.wantOK {
				t.Fatalf("decodeJSONStringByte() = byte %q, width %d, ok %t; want byte %q, width %d, ok %t", gotByte, gotWidth, gotOK, tt.wantByte, tt.wantWidth, tt.wantOK)
			}
		})
	}
}

func TestJSONStringState(t *testing.T) {
	tests := []struct {
		name       string
		raw        json.RawMessage
		wantString bool
		wantEmpty  bool
	}{
		{name: "non-empty string", raw: json.RawMessage(`"abc"`), wantString: true},
		{name: "empty string", raw: json.RawMessage(`""`), wantString: true, wantEmpty: true},
		{name: "null", raw: json.RawMessage(`null`)},
		{name: "number", raw: json.RawMessage(`42`)},
		{name: "missing value"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			isString, isEmpty := jsonStringState(tt.raw)
			if isString != tt.wantString || isEmpty != tt.wantEmpty {
				t.Fatalf("jsonStringState() = string %t, empty %t; want string %t, empty %t", isString, isEmpty, tt.wantString, tt.wantEmpty)
			}
		})
	}
}

func TestJSONStringStateDoesNotDecodeLargeValues(t *testing.T) {
	raw := json.RawMessage(`"` + strings.Repeat("A", 1<<20) + `"`)

	var isString, isEmpty bool
	allocs := testing.AllocsPerRun(10, func() {
		isString, isEmpty = jsonStringState(raw)
	})
	if !isString || isEmpty {
		t.Fatalf("jsonStringState() = string %t, empty %t; want non-empty string", isString, isEmpty)
	}
	if allocs != 0 {
		t.Fatalf("jsonStringState allocated %v times, want 0", allocs)
	}
}
