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
	"crypto/tls"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
)

// CertReloader serves a certificate and key pair from disk, so a rotated pair
// is picked up without a restart.
type CertReloader struct {
	logger   logr.Logger
	certFile string
	keyFile  string
	interval time.Duration

	mu        sync.Mutex
	cert      *tls.Certificate
	checkedAt time.Time
}

// NewCertReloader loads the pair and fails if it is not usable. GetCertificate
// reads the files again at most once per interval.
func NewCertReloader(logger logr.Logger, certFile, keyFile string, interval time.Duration) (*CertReloader, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load TLS certificate: %w", err)
	}
	return &CertReloader{
		logger:    logger,
		certFile:  certFile,
		keyFile:   keyFile,
		interval:  interval,
		cert:      &cert,
		checkedAt: time.Now(),
	}, nil
}

// GetCertificate implements tls.Config.GetCertificate. If the files cannot be
// loaded, it keeps serving the last valid pair.
func (r *CertReloader) GetCertificate(*tls.ClientHelloInfo) (*tls.Certificate, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	if time.Since(r.checkedAt) < r.interval {
		return r.cert, nil
	}
	r.checkedAt = time.Now()

	cert, err := tls.LoadX509KeyPair(r.certFile, r.keyFile)
	if err != nil {
		r.logger.Error(err, "failed to reload TLS certificate, serving the previous one", "certFile", r.certFile)
		return r.cert, nil
	}
	if !slices.EqualFunc(cert.Certificate, r.cert.Certificate, bytes.Equal) {
		r.logger.Info("TLS certificate reloaded", "certFile", r.certFile, "notAfter", cert.Leaf.NotAfter)
		r.cert = &cert
	}
	return r.cert, nil
}
