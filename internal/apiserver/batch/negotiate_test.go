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

package batch

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

func TestWantsHTML(t *testing.T) {
	tests := []struct {
		name    string
		accepts []string
		want    bool
	}{
		{name: "missing header"},
		{name: "empty header", accepts: []string{""}},
		{name: "wildcard any", accepts: []string{"*/*"}},
		{name: "wildcard text", accepts: []string{"text/*"}},
		{name: "application json", accepts: []string{"application/json"}},
		{name: "browser default", accepts: []string{"text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8"}, want: true},
		{name: "exact text html", accepts: []string{"text/html"}, want: true},
		{name: "text html beats wildcard", accepts: []string{"text/html, */*"}, want: true},
		{name: "text html q=0 excluded", accepts: []string{"text/html;q=0"}},
		{name: "text html q=0 beats wildcards", accepts: []string{"text/html;q=0, text/*;q=1, */*;q=1"}},
		{name: "higher q json wins", accepts: []string{"text/html;q=0.5, application/json;q=0.9"}},
		{name: "higher q html wins", accepts: []string{"text/html;q=0.9, application/json;q=0.5"}, want: true},
		{name: "higher q wildcard beats lower q html", accepts: []string{"text/html;q=0.9, */*;q=1.0"}},
		{name: "equal q tie prefers json", accepts: []string{"text/html, application/json"}},
		{name: "equal explicit fractional q tie prefers json", accepts: []string{"text/html;q=0.8, application/json;q=0.8"}},
		{name: "media params do not break equal q json tie", accepts: []string{"text/html;charset=utf-8, application/json"}},
		{name: "codex p2 row1 iso-8859-1 html discarded", accepts: []string{"text/html;charset=iso-8859-1, application/json;q=0.8"}},
		{name: "codex p2 row2 utf-8 charset before q=0 excludes bare html", accepts: []string{"text/html;q=0.9, text/html;charset=UTF-8;q=0, application/json;q=0.5"}},
		{name: "codex p2 row3 q=0 before utf-8 charset excludes bare html", accepts: []string{"text/html;q=0.9, text/html;q=0;charset=UTF-8, application/json;q=0.5"}},
		{name: "codex p2 row4 iso-8859-1 q=0 discarded while bare html wins", accepts: []string{"text/html;charset=iso-8859-1;q=0, text/html;q=1, application/json;q=0.8"}, want: true},
		{name: "unknown html param discarded", accepts: []string{"text/html;level=1, application/json;q=0.8"}},
		{name: "quoted utf-8 charset matches", accepts: []string{`text/html;charset="UTF-8";q=0.9, application/json;q=0.5`}, want: true},
		{name: "quoted escaped utf-8 charset matches", accepts: []string{`text/html;charset="utf-\8";q=0.9, application/json;q=0.5`}, want: true},
		{name: "quoted iso-8859-1 charset discarded", accepts: []string{`text/html;charset="iso-8859-1", application/json;q=0.5`}},
		{name: "duplicate conflicting charset discarded", accepts: []string{"text/html;charset=utf-8;charset=iso-8859-1"}},
		{name: "wildcard with non-utf-8 charset discarded", accepts: []string{"text/*;charset=iso-8859-1"}},
		{name: "any wildcard with unknown param discarded", accepts: []string{"*/*;foo=bar"}},
		{name: "json with utf-8 charset participates in tie break", accepts: []string{"text/html;q=0.8, application/json;charset=utf-8;q=0.8"}},
		{name: "json with iso-8859-1 charset discarded", accepts: []string{"text/html;q=0.5, application/json;charset=iso-8859-1;q=0.9"}, want: true},
		{name: "mixed bare and charset json prefers bare q=1", accepts: []string{"text/html;q=0.5, application/json;q=1, application/json;charset=utf-8;q=0"}},
		{name: "mixed bare and q=0 before charset json prefers bare q=1", accepts: []string{"text/html;q=0.5, application/json;q=1, application/json;q=0;charset=utf-8"}},
		{name: "mixed bare and charset application wildcard prefers bare q=1", accepts: []string{"text/html;q=0.5, application/*;q=1, application/*;charset=utf-8;q=0"}},
		{name: "mixed bare and charset any wildcard prefers bare q=1", accepts: []string{"text/html;q=0.5, */*;q=1, */*;charset=utf-8;q=0"}},
		{name: "multiple header lines combined equal q tie", accepts: []string{"text/html", "application/json"}},
		{name: "multiple header lines combined html higher q", accepts: []string{"application/json;q=0.4", "text/html;q=0.9"}, want: true},
		{name: "multiple header lines combined json higher q", accepts: []string{"text/html;q=0.4", "application/json;q=0.9"}},
		{name: "quoted param containing comma", accepts: []string{`application/json;profile="a,text/html";q=0.5, text/html;q=0.8`}, want: true},
		{name: "quoted param hiding text html does not match", accepts: []string{`application/json;note="text/html"`}},
		{name: "unclosed quote rejected", accepts: []string{`text/html;charset="utf-8`}},
		{name: "malformed sibling ignored while valid html honored", accepts: []string{"invalid, text/html"}, want: true},
		{name: "space around equals on q rejected", accepts: []string{"text/html;q = 1"}},
		{name: "tab around equals on q rejected", accepts: []string{"text/html;q\t=\t1"}},
		{name: "space after equals on q rejected", accepts: []string{"text/html;q= 1"}},
		{name: "space around equals on charset rejected", accepts: []string{"text/html;charset = utf-8"}},
		{name: "malformed token rejected", accepts: []string{"text /html"}},
		{name: "malformed wildcard subtype rejected", accepts: []string{"*/html"}},
		{name: "malformed q rejected", accepts: []string{"text/html;q=abc"}},
		{name: "leading dot q rejected", accepts: []string{"text/html;q=.5"}},
		{name: "out of range q rejected", accepts: []string{"text/html;q=1.5"}},
		{name: "q=1.001 rejected", accepts: []string{"text/html;q=1.001"}},
		{name: "too many q decimals rejected", accepts: []string{"text/html;q=0.1234"}},
		{name: "q=1.000 valid", accepts: []string{"text/html;q=1.000"}, want: true},
		{name: "q=1. trailing dot valid", accepts: []string{"text/html;q=1."}, want: true},
		{name: "q=0. trailing dot valid zero", accepts: []string{"text/html;q=0."}},
		{name: "duplicate q rejected", accepts: []string{"text/html;q=0.9;Q=0.8"}},
		{name: "case insensitive and ows around semicolons", accepts: []string{" \t TEXT/HTML \t ; \t Q=0.9 \t "}, want: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/batches", nil)
			for _, v := range tc.accepts {
				req.Header.Add("Accept", v)
			}
			if got := wantsHTML(req); got != tc.want {
				t.Errorf("wantsHTML(%v) = %t, want %t", tc.accepts, got, tc.want)
			}
		})
	}
}

func TestWantsHTML_ZeroAllocFastPath(t *testing.T) {
	cases := []struct {
		name   string
		accept string
		want   bool
	}{
		{name: "missing"},
		{name: "wildcard", accept: "*/*"},
		{name: "json", accept: "application/json"},
		{name: "text htmlx", accept: "text/htmlx"},
		{name: "quoted text html", accept: `application/json;note="text/html"`},
		{name: "browser accept", accept: "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8", want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/v1/batches", nil)
			if tc.accept != "" {
				req.Header.Set("Accept", tc.accept)
			}
			allocs := testing.AllocsPerRun(100, func() {
				if got := wantsHTML(req); got != tc.want {
					t.Fatalf("wantsHTML(%q) = %t, want %t", tc.accept, got, tc.want)
				}
			})
			if allocs != 0 {
				t.Errorf("wantsHTML(%q) allocs = %.1f, want 0", tc.accept, allocs)
			}
		})
	}
}

func TestAddVaryAccept(t *testing.T) {
	tests := []struct {
		name    string
		initial []string
		want    []string
	}{
		{name: "absent", want: []string{"Accept"}},
		{name: "already present", initial: []string{"Accept"}, want: []string{"Accept"}},
		{name: "already present lowercase", initial: []string{"accept"}, want: []string{"accept"}},
		{name: "present in comma list", initial: []string{"Origin, Accept-Encoding, accept"}, want: []string{"Origin, Accept-Encoding, accept"}},
		{name: "other token present", initial: []string{"Origin"}, want: []string{"Origin", "Accept"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := make(http.Header)
			for _, v := range tc.initial {
				h.Add("Vary", v)
			}
			addVaryAccept(h)
			if got := h.Values("Vary"); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("Vary = %v, want %v", got, tc.want)
			}
		})
	}
}
