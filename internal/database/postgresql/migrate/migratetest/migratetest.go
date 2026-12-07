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

// Package migratetest prepares the schema of a test database. The clients do
// not run DDL, so a test that builds one against a real PostgreSQL applies the
// migrations first.
package migratetest

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql/migrate"
)

// Apply brings the database at url to the current schema version.
func Apply(t testing.TB, url string) {
	t.Helper()
	run(t, url, false)
}

// Adopt applies the migrations to a database that has tables but no version
// record, as the first migrate run does on a database created before
// migrations were versioned. Use it after putting tables into an older shape.
// It reruns every migration, so the tables must predate all of them.
func Adopt(t testing.TB, url string) {
	t.Helper()
	run(t, url, true)
}

func run(t testing.TB, url string, forgetVersion bool) {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	defer pool.Close()
	if forgetVersion {
		if _, err := pool.Exec(ctx, "DROP TABLE IF EXISTS "+migrate.VersionTable); err != nil {
			t.Fatalf("drop %s: %v", migrate.VersionTable, err)
		}
	}
	if _, err := migrate.Run(ctx, pool); err != nil {
		t.Fatalf("apply migrations: %v", err)
	}
}
