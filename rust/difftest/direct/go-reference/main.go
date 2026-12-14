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

// Command go-reference hosts the production Go API or processor for differential
// tests. The only adapter is injecting the test database URL without requiring a
// machine-global /etc/.secrets mount. Dispatch, storage, recovery and HTTP handlers
// are the production implementations.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"gopkg.in/yaml.v3"

	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/common"
	apimetrics "github.com/llm-d/llm-d-batch-gateway/internal/apiserver/metrics"
	"github.com/llm-d/llm-d-batch-gateway/internal/apiserver/server"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/config"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/metrics"
	"github.com/llm-d/llm-d-batch-gateway/internal/processor/worker"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/clientset"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	role := flag.String("role", "", "api or worker")
	path := flag.String("config", "", "test configuration")
	flag.Parse()
	raw, err := os.ReadFile(*path)
	if err != nil {
		return err
	}
	url := os.Getenv("DIRECT_DIFF_DATABASE_URL")
	if url == "" {
		return fmt.Errorf("DIRECT_DIFF_DATABASE_URL is required")
	}
	logger := funcr.NewJSON(func(s string) { fmt.Fprintln(os.Stderr, s) }, funcr.Options{})
	ctx, cancel := signal.NotifyContext(logr.NewContext(context.Background(), logger), syscall.SIGTERM, syscall.SIGINT)
	defer cancel()
	switch *role {
	case "api":
		cfg := common.NewConfig()
		if err := yaml.Unmarshal(raw, cfg); err != nil {
			return err
		}
		cfg.DBClientCfg.PostgreSQLCfg.Url = url
		if err := cfg.Validate(); err != nil {
			return err
		}
		apimetrics.InitMetrics()
		api, err := server.New(ctx, cfg)
		if err != nil {
			return err
		}
		return api.Start(ctx)
	case "worker":
		cfg := config.NewConfig()
		if err := cfg.LoadFromYAML(*path); err != nil {
			return err
		}
		cfg.DBClientCfg.PostgreSQLCfg.Url = url
		if err := cfg.Validate(); err != nil {
			return err
		}
		resolved, err := config.ResolveModelGateways(cfg)
		if err != nil {
			return err
		}
		opts := []clientset.Option{clientset.WithDB(cfg.DBClientCfg), clientset.WithFile(cfg.FileClientCfg)}
		if resolved.Global != nil {
			opts = append(opts, clientset.WithGlobalInference(*resolved.Global))
		}
		if len(resolved.PerModel) > 0 {
			opts = append(opts, clientset.WithPerModelInference(resolved.PerModel))
		}
		clients, err := clientset.NewClientset(ctx, ucom.ComponentProcessor, opts...)
		if err != nil {
			return err
		}
		defer clients.Close()
		if err := metrics.InitMetrics(*cfg); err != nil {
			return err
		}
		hostname, err := os.Hostname()
		if err != nil {
			return err
		}
		proc, err := worker.NewProcessor(cfg, clients, hostname, logger)
		if err != nil {
			return err
		}
		var ready atomic.Bool
		mux := http.NewServeMux()
		mux.Handle("/metrics", metrics.NewMetricsHandler())
		mux.HandleFunc("/ready", func(w http.ResponseWriter, _ *http.Request) {
			if !ready.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
		})
		obs := &http.Server{Addr: cfg.Addr, Handler: mux, ReadHeaderTimeout: time.Second}
		done := make(chan error, 1)
		go func() {
			err := obs.ListenAndServe()
			if !errors.Is(err, http.ErrServerClosed) {
				cancel()
			}
			done <- err
		}()
		err = proc.Run(ctx, func() { ready.Store(true) })
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		closeErr := obs.Shutdown(shutdown)
		obsErr := <-done
		if err != nil {
			return err
		}
		if closeErr != nil {
			return closeErr
		}
		if !errors.Is(obsErr, http.ErrServerClosed) {
			return obsErr
		}
		return nil
	default:
		return fmt.Errorf("role must be api or worker")
	}
}
