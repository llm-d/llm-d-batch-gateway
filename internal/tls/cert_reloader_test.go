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

package tls

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/testr"
)

func writePair(t *testing.T, certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour)}
	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	for file, block := range map[string]*pem.Block{
		certFile: {Type: "CERTIFICATE", Bytes: certDER},
		keyFile:  {Type: "EC PRIVATE KEY", Bytes: keyDER},
	} {
		if err := os.WriteFile(file, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

func newTestReloader(t *testing.T, interval time.Duration) *CertReloader {
	t.Helper()
	dir := t.TempDir()
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	writePair(t, certFile, keyFile)
	r, err := NewCertReloader(testr.New(t), certFile, keyFile, interval)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func servedLeaf(t *testing.T, r *CertReloader) []byte {
	t.Helper()
	cert, err := r.GetCertificate(nil)
	if err != nil {
		t.Fatal(err)
	}
	return cert.Certificate[0]
}

func TestNewCertReloaderFailsWithoutUsablePair(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "missing")
	if _, err := NewCertReloader(testr.New(t), missing, missing, 0); err == nil {
		t.Fatal("expected an error for missing files")
	}
}

func TestCertReloaderGetCertificate(t *testing.T) {
	t.Run("keeps previous pair until new one is valid", func(t *testing.T) {
		r := newTestReloader(t, 0)
		original := servedLeaf(t, r)

		originalKey, err := os.ReadFile(r.keyFile)
		if err != nil {
			t.Fatal(err)
		}
		writePair(t, r.certFile, r.keyFile)
		rotatedKey, err := os.ReadFile(r.keyFile)
		if err != nil {
			t.Fatal(err)
		}

		if err := os.WriteFile(r.keyFile, originalKey, 0o600); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(servedLeaf(t, r), original) {
			t.Fatal("a certificate that does not match its key must not be served")
		}

		if err := os.Remove(r.keyFile); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(servedLeaf(t, r), original) {
			t.Fatal("the previous certificate must be served while a file is missing")
		}

		if err := os.WriteFile(r.keyFile, rotatedKey, 0o600); err != nil {
			t.Fatal(err)
		}
		if bytes.Equal(servedLeaf(t, r), original) {
			t.Fatal("the rotated certificate must be served once the pair is valid")
		}
	})

	t.Run("does not read files within interval", func(t *testing.T) {
		r := newTestReloader(t, time.Hour)
		original := servedLeaf(t, r)

		writePair(t, r.certFile, r.keyFile)
		if !bytes.Equal(servedLeaf(t, r), original) {
			t.Fatal("files were read again before the interval passed")
		}

		r.checkedAt = time.Now().Add(-2 * time.Hour)
		if bytes.Equal(servedLeaf(t, r), original) {
			t.Fatal("files were not read again after the interval passed")
		}
	})

	t.Run("concurrent handshakes", func(t *testing.T) {
		r := newTestReloader(t, 0)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for range 50 {
					if cert, err := r.GetCertificate(nil); err != nil || cert == nil {
						t.Errorf("GetCertificate() = %v, %v", cert, err)
					}
				}
			})
		}
		writePair(t, r.certFile, r.keyFile)
		wg.Wait()
	})
}
