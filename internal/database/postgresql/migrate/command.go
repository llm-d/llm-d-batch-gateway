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
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/go-logr/logr"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql/pgxtls"
	tlspkg "github.com/llm-d/llm-d-batch-gateway/internal/tls"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
)

// Subcommand is the argv[1] value that dispatches a binary into RunCommand.
const Subcommand = "migrate"

// urlEnvVar names the environment variable that carries the connection URL,
// so the password can stay out of the process list.
const urlEnvVar = "POSTGRESQL_URL"

// RunCommand is the `migrate` subcommand shared by all binaries. It connects
// to PostgreSQL, applies pending migrations, and returns.
func RunCommand(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet(Subcommand, flag.ContinueOnError)
	flagURL := fs.String("postgresql-url", "", "PostgreSQL connection URL (default: $"+urlEnvVar+", then "+ucom.SecretKeyPostgreSQLURL+" from the mounted app secret)")
	tlsMinVersion := fs.String("tls-min-version", "", "Minimum TLS version (VersionTLS12, VersionTLS13; default VersionTLS13)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	url, err := connectionURL(*flagURL, ucom.ReadSecretFile)
	if err != nil {
		return err
	}

	minVersion, err := tlspkg.ParseMinVersion(*tlsMinVersion)
	if err != nil {
		return fmt.Errorf("invalid tls-min-version: %w", err)
	}
	poolConfig, err := pgxpool.ParseConfig(url)
	if err != nil {
		return fmt.Errorf("parse connection string: %w", err)
	}
	if err := pgxtls.SetMinVersion(poolConfig.ConnConfig, minVersion); err != nil {
		return fmt.Errorf("configure TLS: %w", err)
	}
	pool, err := pgxpool.NewWithConfig(ctx, poolConfig)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer pool.Close()

	logger := logr.FromContextOrDiscard(ctx)
	logger.Info("applying schema migrations")

	applied, err := Run(ctx, pool)
	if err != nil {
		return err
	}
	for _, m := range applied {
		logger.Info("applied migration", "version", m.Version, "name", m.Name)
	}

	version, err := LatestVersion()
	if err != nil {
		return err
	}
	logger.Info("schema migrations complete", "applied", len(applied), "version", version)
	return nil
}

// connectionURL picks the connection URL: the flag, then the environment,
// then the mounted app secret, which readSecret reads by key name.
func connectionURL(flagURL string, readSecret func(filename string) (string, error)) (string, error) {
	if flagURL != "" {
		return flagURL, nil
	}
	if envURL := os.Getenv(urlEnvVar); envURL != "" {
		return envURL, nil
	}
	secretURL, err := readSecret(ucom.SecretKeyPostgreSQLURL)
	if err != nil {
		return "", fmt.Errorf("read %s secret: %w", ucom.SecretKeyPostgreSQLURL, err)
	}
	if secretURL == "" {
		return "", fmt.Errorf("no PostgreSQL URL: set $%s, pass --postgresql-url, or mount the %s secret", urlEnvVar, ucom.SecretKeyPostgreSQLURL)
	}
	return secretURL, nil
}
