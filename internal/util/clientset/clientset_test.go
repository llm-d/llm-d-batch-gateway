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

package clientset

import (
	"context"
	"errors"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/jackc/pgx/v5/pgxpool"
	"k8s.io/apimachinery/pkg/util/wait"

	dbapi "github.com/llm-d/llm-d-batch-gateway/internal/database/api"
	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql"
	"github.com/llm-d/llm-d-batch-gateway/internal/database/postgresql/migrate/migratetest"
	fsapi "github.com/llm-d/llm-d-batch-gateway/internal/files_store/api"
	sharedcfg "github.com/llm-d/llm-d-batch-gateway/internal/shared/config"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
)

func TestNewPostgreSQLDBClients_ClosesBatchDBOnFileDBFailure(t *testing.T) {
	oldBatch, oldFile, oldClose := newPostgresBatchDB, newPostgresFileDB, closePostgresBatchDB
	t.Cleanup(func() { newPostgresBatchDB, newPostgresFileDB, closePostgresBatchDB = oldBatch, oldFile, oldClose })
	sentinel := &postgresql.PostgresBatchDBClient{}
	fileErr := errors.New("file db init failed")
	type config = postgresql.PostgreSQLConfig
	newPostgresBatchDB = func(context.Context, *config) (*postgresql.PostgresBatchDBClient, error) { return sentinel, nil }
	newPostgresFileDB = func(context.Context, *config) (*postgresql.PostgresFileDBClient, error) { return nil, fileErr }
	var closed *postgresql.PostgresBatchDBClient
	closePostgresBatchDB = func(c *postgresql.PostgresBatchDBClient) error {
		closed = c
		return nil
	}
	batch, file, err := NewPostgreSQLDBClients(t.Context(), &config{Url: "postgres://unused"})
	if !errors.Is(err, fileErr) || batch != nil || file != nil || closed != sentinel {
		t.Fatalf("got (%v, %v, %v), closed %p, want (nil, nil, file error), closed %p", batch, file, err, closed, sentinel)
	}
}

type closeStub struct {
	dbapi.BatchPriorityQueueClient
	dbapi.BatchEventChannelClient
	dbapi.ResumableStore
	dbapi.BatchDBClient
	fsapi.BatchFilesClient
	order *[]string
	name  string
}

func (s *closeStub) Close() error {
	*s.order = append(*s.order, s.name)
	return nil
}

// FileDB and BatchDB have different methods with the same names.
type closeFileDBStub struct {
	dbapi.FileDBClient
	closer *closeStub
}

func (s *closeFileDBStub) Close() error { return s.closer.Close() }

func TestClientset_CloseOrder(t *testing.T) {
	var order []string
	stub := func(name string) *closeStub { return &closeStub{order: &order, name: name} }
	cs := Clientset{
		Queue: stub("queue"), Event: stub("event"), Resumable: stub("resumable"),
		BatchDB: stub("batch_db"), FileDB: &closeFileDBStub{closer: stub("file_db")}, File: stub("file"),
	}
	want := []string{"queue", "event", "resumable", "batch_db", "file_db", "file"}
	if err := cs.Close(); err != nil || !slices.Equal(order, want) {
		t.Fatalf("close order = %v, want %v, err=%v", order, want, err)
	}
}

func TestNewPostgreSQLDBClients_CancelledContextClosesPoolPG(t *testing.T) {
	rawURL := os.Getenv("TEST_POSTGRES_URL")
	if rawURL == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	migratetest.Apply(t, rawURL)
	u, err := url.Parse(rawURL)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	config := func(app string) postgresql.PostgreSQLConfig {
		q.Set("application_name", app)
		u.RawQuery = q.Encode()
		return postgresql.PostgreSQLConfig{Url: u.String()}
	}
	observer, err := pgxpool.New(t.Context(), rawURL)
	if err != nil {
		t.Fatal(err)
	}
	defer observer.Close()
	waitForZeroConns := func(app string) {
		t.Helper()
		err := wait.PollUntilContextTimeout(t.Context(), 25*time.Millisecond, 3*time.Second, true, func(ctx context.Context) (bool, error) {
			var n int
			err := observer.QueryRow(ctx, "SELECT count(*) FROM pg_stat_activity WHERE application_name = $1", app).Scan(&n)
			return n == 0, err
		})
		if err != nil {
			t.Fatalf("waiting for %s connections to close: %v", app, err)
		}
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var fired atomic.Bool
	logger := funcr.New(func(_, args string) {
		if strings.Contains(args, `"msg"="NewPostgresBatchDBClient: client created successfully"`) {
			fired.Store(true)
			cancel()
		}
	}, funcr.Options{Verbosity: 5})
	const appName = "bg792-cancel-leak-test"
	cfg := config(appName)
	batch, file, err := NewPostgreSQLDBClients(logr.NewContext(ctx, logger), &cfg)
	if batch != nil {
		_ = (&Clientset{BatchDB: batch, FileDB: file}).Close()
	}
	if !fired.Load() || !errors.Is(err, context.Canceled) || batch != nil || file != nil {
		t.Fatalf("expected cancellation after batch DB init, fired=%t err=%v", fired.Load(), err)
	}
	waitForZeroConns(appName)

	const normalApp = "bg792-normal-apiserver"
	db := sharedcfg.DBClientConfig{Type: sharedcfg.DBTypePostgreSQL, PostgreSQLCfg: config(normalApp)}
	cs, err := NewClientset(t.Context(), ucom.ComponentApiserver, WithDB(db))
	if err != nil {
		t.Fatal(err)
	}
	wired := cs.Resumable != nil
	if err := cs.Close(); err != nil || !wired {
		t.Fatalf("apiserver resumable wired=%t, close error=%v", wired, err)
	}
	waitForZeroConns(normalApp)
}
