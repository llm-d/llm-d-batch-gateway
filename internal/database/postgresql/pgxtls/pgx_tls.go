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

// Package pgxtls applies Batch Gateway's TLS policy to pgx connection settings.
package pgxtls

import (
	"crypto/tls"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// SetMinVersion sets the minimum version for every TLS connection attempt.
// It preserves the *tls.Config pointers because pgx keys the sslcert and
// sslkey loaders by those pointers.
func SetMinVersion(cfg *pgx.ConnConfig, version uint16) error {
	if version == 0 {
		return nil
	}
	if err := rejectPlaintextFallback(cfg, version); err != nil {
		return err
	}
	if cfg.TLSConfig != nil {
		cfg.TLSConfig.MinVersion = version
	}
	for _, fallback := range cfg.Fallbacks {
		if fallback.TLSConfig != nil {
			fallback.TLSConfig.MinVersion = version
		}
	}
	return nil
}

func rejectPlaintextFallback(cfg *pgx.ConnConfig, version uint16) error {
	if version <= tls.VersionTLS12 {
		return nil
	}
	if cfg.TLSConfig == nil {
		for _, fallback := range cfg.Fallbacks {
			if fallback.TLSConfig != nil {
				return fmt.Errorf("sslmode=allow tries plaintext first and uses TLS only as a fallback; use sslmode=require, verify-ca or verify-full, use sslmode=disable for no TLS, or set tls_min_version to VersionTLS12")
			}
		}
		return nil
	}
	for _, fallback := range cfg.Fallbacks {
		if fallback.TLSConfig == nil {
			return fmt.Errorf("sslmode=prefer can fall back to plaintext when TLS 1.3 fails; use sslmode=require, verify-ca, or verify-full, use sslmode=disable for no TLS, or set tls_min_version to VersionTLS12")
		}
	}
	return nil
}
