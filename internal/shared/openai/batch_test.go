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

package openai

import (
	"strings"
	"testing"
)

func validRequest() CreateBatchRequest {
	return CreateBatchRequest{
		InputFileID:      "file_abc123",
		Endpoint:         EndpointChatCompletions,
		CompletionWindow: "24h",
	}
}

func TestEndpointAllowlist(t *testing.T) {
	t.Run("defaults and extensions", func(t *testing.T) {
		defaults := EndpointAllowlist{}
		for _, endpoint := range []Endpoint{
			EndpointResponses,
			EndpointChatCompletions,
			EndpointEmbeddings,
			EndpointCompletions,
			EndpointModerations,
		} {
			if !defaults.IsValid(endpoint.String()) {
				t.Errorf("zero-value allowlist rejected default endpoint %q", endpoint)
			}
		}
		if defaults.IsValid("/v1/classify") {
			t.Error("zero-value allowlist accepted an unconfigured extension")
		}

		allowlist, err := NewEndpointAllowlist([]string{
			"/v1/classify",
			"/v1/pooling",
			"/v1/classify",
			"/v1/model.v2/classify",
			EndpointChatCompletions.String()})
		if err != nil {
			t.Fatalf("NewEndpointAllowlist() unexpected error: %v", err)
		}
		for _, endpoint := range []string{
			EndpointChatCompletions.String(),
			"/v1/classify",
			"/v1/pooling",
			"/v1/model.v2/classify",
		} {
			if !allowlist.IsValid(endpoint) {
				t.Errorf("configured allowlist rejected endpoint %q", endpoint)
			}
		}
		if allowlist.IsValid("/v1/unconfigured") {
			t.Error("configured allowlist accepted an unconfigured extension")
		}
	})

	t.Run("invalid paths", func(t *testing.T) {
		for _, endpoint := range []string{
			"",
			"v1/classify",
			"//example.com/v1/classify",
			"/v1/classify?mode=test",
			"/v1/classify#fragment",
			"/v1/%63lassify",
			"/v1/allowed/../admin",
			"/v1/./classify",
			"/v1/classify/.",
			"/v1/classify/..",
			"/../admin",
			"/v1//classify",
			"/v1/%2e%2e/admin",
		} {
			if _, err := NewEndpointAllowlist([]string{endpoint}); err == nil {
				t.Errorf("NewEndpointAllowlist(%q) expected error", endpoint)
			}
		}
	})
}

func TestValidateWithEndpointAllowlist(t *testing.T) {
	req := validRequest()
	req.Endpoint = "/v1/classify"
	if err := req.Validate(); err == nil {
		t.Error("Validate() accepted an extension without an allowlist")
	}
	allowlist, err := NewEndpointAllowlist([]string{"/v1/classify"})
	if err != nil {
		t.Fatalf("NewEndpointAllowlist() unexpected error: %v", err)
	}
	if err := req.ValidateWithEndpointAllowlist(allowlist); err != nil {
		t.Errorf("ValidateWithEndpointAllowlist() rejected configured extension: %v", err)
	}
	req.Endpoint = "/v1/pooling"
	if err := req.ValidateWithEndpointAllowlist(allowlist); err == nil {
		t.Error("ValidateWithEndpointAllowlist() accepted unconfigured extension")
	}
}

func TestValidate_CompletionWindow(t *testing.T) {
	cases := []struct {
		name    string
		window  string
		wantErr string // empty means the window must be accepted
	}{
		{name: "24h", window: "24h"},
		{name: "1h", window: "1h"},
		{name: "90m", window: "90m"},
		{name: "not a duration", window: "abc", wantErr: "must be a valid duration"},
		{name: "negative", window: "-24h", wantErr: "must be a positive duration"},
		{name: "negative 1ns", window: "-1ns", wantErr: "must be a positive duration"},
		{name: "zero with unit", window: "0s", wantErr: "must be a positive duration"},
		{name: "bare zero", window: "0", wantErr: "must be a positive duration"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := validRequest()
			req.CompletionWindow = tc.window
			err := req.Validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Errorf("Validate() rejected completion_window %q: %v", tc.window, err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() accepted completion_window %q, want error", tc.window)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("Validate() error = %q, want it to contain %q", err.Error(), tc.wantErr)
			}
		})
	}
}

func TestValidate_MetadataTooManyKeys(t *testing.T) {
	req := validRequest()
	req.Metadata = make(map[string]string, 17)
	for i := range 17 {
		req.Metadata[string(rune('a'+i))+"key"] = "val"
	}
	err := req.Validate()
	if err == nil {
		t.Fatal("expected error for >16 metadata keys")
	}
	if !strings.Contains(err.Error(), "too many keys") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestValidate_MetadataKeyTooLong(t *testing.T) {
	req := validRequest()
	req.Metadata = map[string]string{
		strings.Repeat("k", 65): "val",
	}
	err := req.Validate()
	if err == nil {
		t.Fatal("expected error for key >64 chars")
	}
	if !strings.Contains(err.Error(), "key exceeds 64 characters") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestValidate_MetadataValueTooLong(t *testing.T) {
	req := validRequest()
	req.Metadata = map[string]string{
		"key": strings.Repeat("v", 513),
	}
	err := req.Validate()
	if err == nil {
		t.Fatal("expected error for value >512 chars")
	}
	if !strings.Contains(err.Error(), "exceeds 512 characters") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func TestValidate_MetadataAtLimits(t *testing.T) {
	req := validRequest()
	req.Metadata = make(map[string]string, 16)
	for i := range 16 {
		key := strings.Repeat("k", 64-1) + string(rune('a'+i))
		req.Metadata[key] = strings.Repeat("v", 512)
	}
	if err := req.Validate(); err != nil {
		t.Errorf("expected no error at exact limits, got: %v", err)
	}
}

func TestBatchStatus_IsCancellable(t *testing.T) {
	cases := []struct {
		status BatchStatus
		want   bool
	}{
		{BatchStatusValidating, true},
		{BatchStatusInProgress, true},
		{BatchStatusCancelling, true},
		{BatchStatusCompleted, false},
		{BatchStatusFailed, false},
		{BatchStatusCancelled, false},
		{BatchStatusExpired, false},
		{BatchStatusFinalizing, false},
	}
	for _, tc := range cases {
		if got := tc.status.IsCancellable(); got != tc.want {
			t.Errorf("IsCancellable(%q) = %v, want %v", tc.status, got, tc.want)
		}
	}
}

func TestValidate_MetadataLimitsCountCharactersNotBytes(t *testing.T) {
	// "é" is 2 bytes and "日" is 3 bytes in UTF-8, so these are within the
	// character limits but well over them in bytes.
	req := validRequest()
	req.Metadata = map[string]string{
		strings.Repeat("日", 64): strings.Repeat("é", 512),
	}
	if err := req.Validate(); err != nil {
		t.Fatalf("Validate() rejected a 64-character key and a 512-character value: %v", err)
	}

	req.Metadata = map[string]string{strings.Repeat("日", 65): "val"}
	if err := req.Validate(); err == nil || !strings.Contains(err.Error(), "key exceeds 64 characters") {
		t.Errorf("Validate() error = %v, want the 64-character key error", err)
	}

	req.Metadata = map[string]string{"key": strings.Repeat("é", 513)}
	if err := req.Validate(); err == nil || !strings.Contains(err.Error(), "exceeds 512 characters") {
		t.Errorf("Validate() error = %v, want the 512-character value error", err)
	}
}
