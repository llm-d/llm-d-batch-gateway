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

package migrate

import (
	"errors"
	"testing"
)

func TestConnectionURL(t *testing.T) {
	errRead := errors.New("permission denied")
	tests := []struct {
		name      string
		flagURL   string
		envURL    string
		secretURL string
		secretErr error
		want      string
		wantErr   error
		wantAny   bool // any error
	}{
		{name: "flag wins over the environment and the secret", flagURL: "postgres://flag", envURL: "postgres://env", secretURL: "postgres://secret", want: "postgres://flag"},
		{name: "environment wins over the secret", envURL: "postgres://env", secretURL: "postgres://secret", want: "postgres://env"},
		{name: "secret when the flag and the environment are unset", secretURL: "postgres://secret", want: "postgres://secret"},
		{name: "error when the secret is not mounted either", wantAny: true},
		{name: "error reading the secret is returned", secretErr: errRead, wantErr: errRead},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(urlEnvVar, tt.envURL)
			readSecret := func(string) (string, error) { return tt.secretURL, tt.secretErr }

			got, err := connectionURL(tt.flagURL, readSecret)
			switch {
			case tt.wantErr != nil:
				if !errors.Is(err, tt.wantErr) {
					t.Fatalf("connectionURL error = %v, want %v", err, tt.wantErr)
				}
			case tt.wantAny:
				if err == nil {
					t.Fatalf("connectionURL = %q, want an error", got)
				}
			case err != nil:
				t.Fatalf("connectionURL: %v", err)
			}
			if got != tt.want {
				t.Fatalf("connectionURL = %q, want %q", got, tt.want)
			}
		})
	}
}
