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

package pgxtls

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

func TestSetMinVersion(t *testing.T) {
	cfg, err := pgx.ParseConfig("postgresql://user:pass@localhost/db?sslmode=require")
	if err != nil {
		t.Fatalf("pgx.ParseConfig: %v", err)
	}
	original := cfg.TLSConfig

	if err := SetMinVersion(cfg, tls.VersionTLS13); err != nil {
		t.Fatalf("SetMinVersion: %v", err)
	}

	if cfg.TLSConfig == nil || cfg.TLSConfig.MinVersion != tls.VersionTLS13 {
		t.Fatalf("unexpected primary TLS config: %+v", cfg.TLSConfig)
	}
	if cfg.TLSConfig != original {
		t.Fatal("SetMinVersion replaced the pgx TLS config pointer")
	}
	for _, fallback := range cfg.Fallbacks {
		if fallback.TLSConfig != nil && fallback.TLSConfig.MinVersion != tls.VersionTLS13 {
			t.Fatalf("fallback MinVersion = %v, want %v", fallback.TLSConfig.MinVersion, tls.VersionTLS13)
		}
	}
}

func TestSetMinVersionPreservesPgxClientCertificateLoader(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := writeClientCertificate(t, dir)
	dsn := fmt.Sprintf("host=localhost sslmode=require sslcert='%s' sslkey='%s'",
		filepath.ToSlash(certPath), filepath.ToSlash(keyPath))

	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("pgx.ParseConfig: %v", err)
	}
	if cfg.TLSConfig == nil {
		t.Fatal("expected a non-nil TLS config")
	}
	original := cfg.TLSConfig

	if err := SetMinVersion(cfg, tls.VersionTLS12); err != nil {
		t.Fatalf("SetMinVersion: %v", err)
	}

	// pgx keys the sslcert/sslkey loader by this *tls.Config pointer.
	if cfg.TLSConfig != original {
		t.Fatal("SetMinVersion replaced the pgx TLS config pointer")
	}
	if cfg.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("MinVersion = %v, want %v", cfg.TLSConfig.MinVersion, tls.VersionTLS12)
	}
}

func TestSetMinVersionSupportsCertificateVerificationModes(t *testing.T) {
	tests := []struct {
		name    string
		sslmode string
		version uint16
	}{
		{name: "TLS 1.2 with sslmode verify-ca", sslmode: "verify-ca", version: tls.VersionTLS12},
		{name: "TLS 1.3 with sslmode verify-ca", sslmode: "verify-ca", version: tls.VersionTLS13},
		{name: "TLS 1.2 with sslmode verify-full", sslmode: "verify-full", version: tls.VersionTLS12},
		{name: "TLS 1.3 with sslmode verify-full", sslmode: "verify-full", version: tls.VersionTLS13},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := pgx.ParseConfig("postgresql://user:pass@localhost/db?sslmode=" + tt.sslmode)
			if err != nil {
				t.Fatalf("pgx.ParseConfig: %v", err)
			}
			if cfg.TLSConfig == nil {
				t.Fatal("expected a non-nil TLS config")
			}
			original := cfg.TLSConfig

			if err := SetMinVersion(cfg, tt.version); err != nil {
				t.Fatalf("SetMinVersion: %v", err)
			}

			if cfg.TLSConfig != original {
				t.Fatal("SetMinVersion replaced the pgx TLS config pointer")
			}
			if cfg.TLSConfig.MinVersion != tt.version {
				t.Fatalf("MinVersion = %v, want %v", cfg.TLSConfig.MinVersion, tt.version)
			}
			for _, fallback := range cfg.Fallbacks {
				if fallback.TLSConfig == nil {
					t.Fatalf("%s unexpectedly allows a plaintext fallback", tt.sslmode)
				}
				if fallback.TLSConfig.MinVersion != tt.version {
					t.Fatalf("fallback MinVersion = %v, want %v", fallback.TLSConfig.MinVersion, tt.version)
				}
			}
		})
	}
}

func TestSetMinVersionHandlesOmittedSSLMode(t *testing.T) {
	cfg, err := pgx.ParseConfig("postgresql://user:pass@localhost/db")
	if err != nil {
		t.Fatalf("pgx.ParseConfig: %v", err)
	}

	err = SetMinVersion(cfg, tls.VersionTLS13)
	if err == nil {
		t.Fatal("expected TLS 1.3 to reject the implicit sslmode=prefer plaintext fallback")
	}
	if !strings.Contains(err.Error(), "sslmode=prefer") {
		t.Fatalf("unexpected error: %v", err)
	}

	cfg, err = pgx.ParseConfig("postgresql://user:pass@localhost/db")
	if err != nil {
		t.Fatalf("pgx.ParseConfig: %v", err)
	}
	if err := SetMinVersion(cfg, tls.VersionTLS12); err != nil {
		t.Fatalf("TLS 1.2 compatibility mode rejected an omitted sslmode: %v", err)
	}
	if cfg.TLSConfig == nil || cfg.TLSConfig.MinVersion != tls.VersionTLS12 {
		t.Fatalf("unexpected TLS config: %+v", cfg.TLSConfig)
	}

	var plaintextFallback bool
	for _, fallback := range cfg.Fallbacks {
		if fallback.TLSConfig == nil {
			plaintextFallback = true
			break
		}
	}
	if !plaintextFallback {
		t.Fatal("expected TLS 1.2 compatibility mode to retain the implicit plaintext fallback")
	}
}

func TestSetMinVersionRejectsPlaintextFallback(t *testing.T) {
	tests := []struct {
		name    string
		sslmode string
		version uint16
		wantErr bool
	}{
		{name: "TLS 1.3 rejects sslmode prefer", sslmode: "prefer", version: tls.VersionTLS13, wantErr: true},
		{name: "TLS 1.3 rejects sslmode allow", sslmode: "allow", version: tls.VersionTLS13, wantErr: true},
		{name: "TLS 1.2 permits sslmode prefer", sslmode: "prefer", version: tls.VersionTLS12},
		{name: "TLS 1.2 permits sslmode allow", sslmode: "allow", version: tls.VersionTLS12},
		{name: "TLS 1.3 permits sslmode disable", sslmode: "disable", version: tls.VersionTLS13},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, err := pgx.ParseConfig("postgresql://user:pass@localhost/db?sslmode=" + tt.sslmode)
			if err != nil {
				t.Fatalf("pgx.ParseConfig: %v", err)
			}

			err = SetMinVersion(cfg, tt.version)
			if (err != nil) != tt.wantErr {
				t.Fatalf("SetMinVersion error = %v, wantErr %v", err, tt.wantErr)
			}
			if tt.wantErr &&
				(!strings.Contains(err.Error(), "sslmode=require") ||
					!strings.Contains(err.Error(), "verify-ca") ||
					!strings.Contains(err.Error(), "verify-full") ||
					!strings.Contains(err.Error(), "sslmode=disable")) {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

func writeClientCertificate(t *testing.T, dir string) (certPath string, keyPath string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate private key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "Test SQL client"},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal private key: %v", err)
	}

	certPath = filepath.Join(dir, "client.crt")
	keyPath = filepath.Join(dir, "client.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}), 0o600); err != nil {
		t.Fatalf("write certificate: %v", err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatalf("write private key: %v", err)
	}
	return certPath, keyPath
}
