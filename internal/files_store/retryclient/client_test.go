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

package retryclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/llm-d/llm-d-batch-gateway/internal/files_store/api"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/retry"
)

type mockFilesClient struct {
	storeCalls        int
	retrieveCalls     int
	deleteCalls       int
	deletePrefixCalls int
	failUntil         int
}

func (m *mockFilesClient) Store(_ context.Context, _, _ string, _, _ int64, _ io.Reader) (*api.BatchFileMetadata, error) {
	m.storeCalls++
	if m.storeCalls <= m.failUntil {
		return nil, errors.New("transient store error")
	}
	return &api.BatchFileMetadata{Size: 100}, nil
}

func (m *mockFilesClient) Retrieve(_ context.Context, _, _ string) (io.ReadCloser, *api.BatchFileMetadata, error) {
	m.retrieveCalls++
	if m.retrieveCalls <= m.failUntil {
		return nil, nil, errors.New("transient retrieve error")
	}
	return io.NopCloser(bytes.NewReader([]byte("data"))), &api.BatchFileMetadata{Size: 4}, nil
}

func (m *mockFilesClient) Delete(_ context.Context, _, _ string) error {
	m.deleteCalls++
	if m.deleteCalls <= m.failUntil {
		return errors.New("transient delete error")
	}
	return nil
}

func (m *mockFilesClient) DeletePrefix(_ context.Context, _, _ string) (int, error) {
	m.deletePrefixCalls++
	if m.deletePrefixCalls <= m.failUntil {
		return 0, errors.New("transient delete prefix error")
	}
	return 2, nil
}

func (m *mockFilesClient) OpenStream(_ context.Context, _, _ string) (api.StreamWriter, error) {
	return nil, errors.New("not implemented")
}

func (m *mockFilesClient) Close() error { return nil }

func retryCfg() retry.Config {
	return retry.Config{MaxRetries: 3, InitialBackoff: time.Millisecond, MaxBackoff: time.Millisecond}
}

type nonSeekableReader struct {
	data []byte
	pos  int
}

type stagedStoreMock struct {
	files         map[string][]byte
	deleted       map[string]bool
	openNames     []string
	storeReads    []string
	storeCalls    int
	failStoreFor  int
	deleteCalls   int
	failDeleteFor int
}

func (m *stagedStoreMock) Store(_ context.Context, fileName, _ string, _, _ int64, reader io.Reader) (*api.BatchFileMetadata, error) {
	m.storeCalls++
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	m.storeReads = append(m.storeReads, string(data))
	if m.storeCalls <= m.failStoreFor {
		return nil, errors.New("transient store error")
	}
	m.files[fileName] = data
	return &api.BatchFileMetadata{Location: fileName, Size: int64(len(data))}, nil
}

func (m *stagedStoreMock) Retrieve(_ context.Context, fileName, _ string) (io.ReadCloser, *api.BatchFileMetadata, error) {
	data, ok := m.files[fileName]
	if !ok {
		return nil, nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(data)), &api.BatchFileMetadata{Location: fileName, Size: int64(len(data))}, nil
}

func (m *stagedStoreMock) Delete(ctx context.Context, fileName, _ string) error {
	m.deleteCalls++
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.deleteCalls <= m.failDeleteFor {
		return errors.New("transient delete error")
	}
	delete(m.files, fileName)
	m.deleted[fileName] = true
	return nil
}

func (m *stagedStoreMock) DeletePrefix(_ context.Context, _, _ string) (int, error) {
	return 0, nil
}

func (m *stagedStoreMock) OpenStream(_ context.Context, fileName, _ string) (api.StreamWriter, error) {
	m.openNames = append(m.openNames, fileName)
	return &stagedStoreWriter{client: m, key: fileName}, nil
}

func (m *stagedStoreMock) Close() error {
	return nil
}

type stagedStoreWriter struct {
	client *stagedStoreMock
	key    string
	data   bytes.Buffer
}

func (w *stagedStoreWriter) Write(p []byte) (int, error) {
	return w.data.Write(p)
}

func (w *stagedStoreWriter) Commit(_ context.Context) (*api.BatchFileMetadata, error) {
	data := w.data.Bytes()
	w.client.files[w.key] = data
	return &api.BatchFileMetadata{Location: w.key, Size: int64(len(data))}, nil
}

func (w *stagedStoreWriter) Abort(_ context.Context) error {
	return nil
}

func (r *nonSeekableReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

type failingSeekerReader struct {
	data      []byte
	pos       int
	seekCalls int
}

func (r *failingSeekerReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func (r *failingSeekerReader) Seek(offset int64, whence int) (int64, error) {
	r.seekCalls++
	return 0, errors.New("seek failed")
}

func TestStore_SucceedsAfterRetry(t *testing.T) {
	mock := &mockFilesClient{failUntil: 2}
	c := New(mock, retryCfg(), "test")

	meta, err := c.Store(context.Background(), "f.txt", "folder", 0, 0, bytes.NewReader([]byte("data")))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta.Size != 100 {
		t.Fatalf("expected size 100, got %d", meta.Size)
	}
	if mock.storeCalls != 3 {
		t.Fatalf("expected 3 store calls, got %d", mock.storeCalls)
	}
}

func TestStore_ExhaustsRetries(t *testing.T) {
	mock := &mockFilesClient{failUntil: 10}
	c := New(mock, retryCfg(), "test")

	_, err := c.Store(context.Background(), "f.txt", "folder", 0, 0, bytes.NewReader([]byte("data")))
	if err == nil {
		t.Fatal("expected error after exhausting retries")
	}
	if mock.storeCalls != 4 { // 1 initial + 3 retries
		t.Fatalf("expected 4 store calls, got %d", mock.storeCalls)
	}
}

func TestStore_NoRetryOnZeroConfig(t *testing.T) {
	mock := &mockFilesClient{failUntil: 1}
	c := New(mock, retry.Config{MaxRetries: 0}, "test")

	_, err := c.Store(context.Background(), "f.txt", "folder", 0, 0, bytes.NewReader([]byte("data")))
	if err == nil {
		t.Fatal("expected error")
	}
	if mock.storeCalls != 1 {
		t.Fatalf("expected 1 store call, got %d", mock.storeCalls)
	}
}

func TestStore_NonSeekableReaderRetriesThroughStaging(t *testing.T) {
	mock := &stagedStoreMock{files: map[string][]byte{}, deleted: map[string]bool{}, failStoreFor: 2}
	c := New(mock, retryCfg(), "test")

	reader := &nonSeekableReader{data: []byte("data")}
	meta, err := c.Store(context.Background(), "f.txt", "folder", 0, 0, reader)
	if err != nil {
		t.Fatal(err)
	}
	if meta == nil || meta.Size != int64(len("data")) {
		t.Fatalf("unexpected metadata: %+v", meta)
	}
	if mock.storeCalls != 3 {
		t.Fatalf("expected 3 store calls for non-seekable reader, got %d", mock.storeCalls)
	}
}

func TestStore_NonSeekableReaderRejectsBeforeFinalStore(t *testing.T) {
	mock := &stagedStoreMock{files: map[string][]byte{}, deleted: map[string]bool{}}
	c := New(mock, retryCfg(), "test")

	reader := &nonSeekableReader{data: []byte("too large")}
	_, err := c.Store(context.Background(), "f.txt", "folder", 4, 1, reader)
	if !errors.Is(err, api.ErrFileTooLarge) {
		t.Fatalf("error = %v, want %v", err, api.ErrFileTooLarge)
	}
	if mock.storeCalls != 0 {
		t.Fatalf("oversized upload made %d final store calls, want 0", mock.storeCalls)
	}
	if len(mock.files) != 0 {
		t.Fatalf("rejected upload left files: %v", mock.files)
	}
}

func TestOpenStagedStream_RetriesFinalStore(t *testing.T) {
	mock := &stagedStoreMock{files: map[string][]byte{}, deleted: map[string]bool{}, failStoreFor: 2}
	client := New(mock, retryCfg(), "test")

	writer, err := client.OpenStagedStream(context.Background(), "final.txt", "folder", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	meta, err := writer.Commit(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if meta.Size != int64(len("data")) {
		t.Fatalf("size = %d, want %d", meta.Size, len("data"))
	}
	if mock.storeCalls != 3 {
		t.Fatalf("expected 3 final store attempts, got %d", mock.storeCalls)
	}
	wantReads := []string{"data", "data", "data"}
	if !reflect.DeepEqual(mock.storeReads, wantReads) {
		t.Fatalf("store reads = %v, want %v", mock.storeReads, wantReads)
	}
	if string(mock.files["final.txt"]) != "data" {
		t.Fatalf("final file = %q, want %q", mock.files["final.txt"], "data")
	}
	for _, stagingName := range mock.openNames {
		if _, exists := mock.files[stagingName]; exists {
			t.Fatalf("staging file %q was not removed", stagingName)
		}
		if !mock.deleted[stagingName] {
			t.Fatalf("staging file %q was not deleted", stagingName)
		}
	}
}

func TestOpenStagedStream_UsesIndependentShortStagingName(t *testing.T) {
	mock := &stagedStoreMock{files: map[string][]byte{}, deleted: map[string]bool{}}
	client := New(mock, retryCfg(), "test")
	longFileName := "file_" + strings.Repeat("x", 240) + ".wav"

	writer, err := client.OpenStagedStream(context.Background(), longFileName, "folder", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(mock.openNames) != 1 {
		t.Fatalf("opened %d staging names, want 1", len(mock.openNames))
	}
	stagingName := mock.openNames[0]
	if !strings.HasPrefix(stagingName, ".upload-") {
		t.Fatalf("staging name = %q, want .upload- prefix", stagingName)
	}
	if len(stagingName) >= 255 {
		t.Fatalf("staging name length = %d, want less than 255", len(stagingName))
	}
	if strings.Contains(stagingName, longFileName) {
		t.Fatalf("staging name contains final file name: %q", stagingName)
	}
	if err := writer.Abort(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestOpenStagedStream_RetriesStagingCleanup(t *testing.T) {
	mock := &stagedStoreMock{
		files:         map[string][]byte{},
		deleted:       map[string]bool{},
		failDeleteFor: 2,
	}
	client := New(mock, retryCfg(), "test")

	writer, err := client.OpenStagedStream(context.Background(), "final.txt", "folder", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Commit(context.Background()); err != nil {
		t.Fatal(err)
	}
	if mock.deleteCalls != 3 {
		t.Fatalf("expected 3 staging delete attempts, got %d", mock.deleteCalls)
	}
	for _, stagingName := range mock.openNames {
		if _, exists := mock.files[stagingName]; exists {
			t.Fatalf("staging file %q was not removed", stagingName)
		}
		if !mock.deleted[stagingName] {
			t.Fatalf("staging file %q was not deleted", stagingName)
		}
	}
}

func TestOpenStagedStream_CleanupOutlivesCancel(t *testing.T) {
	mock := &stagedStoreMock{files: map[string][]byte{}, deleted: map[string]bool{}}
	client := New(mock, retryCfg(), "test")

	ctx, cancel := context.WithCancel(context.Background())
	writer, err := client.OpenStagedStream(ctx, "final.txt", "folder", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, err := writer.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	for _, stagingName := range mock.openNames {
		if _, exists := mock.files[stagingName]; exists {
			t.Fatalf("cancelled request left staging file %q", stagingName)
		}
		if !mock.deleted[stagingName] {
			t.Fatalf("cancelled request did not delete staging file %q", stagingName)
		}
	}
}

func TestOpenStagedStream_AbortDoesNotStoreFinalFile(t *testing.T) {
	mock := &stagedStoreMock{files: map[string][]byte{}, deleted: map[string]bool{}}
	client := New(mock, retryCfg(), "test")

	writer, err := client.OpenStagedStream(context.Background(), "final.txt", "folder", 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Abort(context.Background()); err != nil {
		t.Fatal(err)
	}

	if mock.storeCalls != 0 {
		t.Fatalf("aborted upload made %d final store calls, want 0", mock.storeCalls)
	}
	if len(mock.files) != 0 {
		t.Fatalf("aborted upload left files: %v", mock.files)
	}
	if _, err := writer.Commit(context.Background()); err == nil {
		t.Fatal("expected an error when committing after abort")
	}
}

func TestStore_SeekFailureAbortsImmediately(t *testing.T) {
	mock := &mockFilesClient{failUntil: 1}
	c := New(mock, retryCfg(), "test")

	reader := &failingSeekerReader{data: []byte("data")}
	_, err := c.Store(context.Background(), "f.txt", "folder", 0, 0, reader)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "seek failed") {
		t.Fatalf("expected seek failure error, got %v", err)
	}
	if mock.storeCalls != 1 {
		t.Fatalf("expected abort after first failed store, got %d calls", mock.storeCalls)
	}
	if reader.seekCalls != 1 {
		t.Fatalf("expected 1 seek attempt, got %d", reader.seekCalls)
	}
}

// permanentErrClient is a mock that returns a fixed error on every call, used to
// verify that permanent sentinels are not retried (call count stays 1) while the
// returned error still unwraps to the bare sentinel so callers' errors.Is match.
type permanentErrClient struct {
	storeErr    error
	retrieveErr error
	deleteErr   error
	storeCalls  int
	retrCalls   int
	delCalls    int
}

func (m *permanentErrClient) Store(_ context.Context, _, _ string, _, _ int64, _ io.Reader) (*api.BatchFileMetadata, error) {
	m.storeCalls++
	return nil, m.storeErr
}

func (m *permanentErrClient) Retrieve(_ context.Context, _, _ string) (io.ReadCloser, *api.BatchFileMetadata, error) {
	m.retrCalls++
	return nil, nil, m.retrieveErr
}

func (m *permanentErrClient) Delete(_ context.Context, _, _ string) error {
	m.delCalls++
	return m.deleteErr
}

func (m *permanentErrClient) DeletePrefix(_ context.Context, _, _ string) (int, error) {
	return 0, errors.New("not implemented")
}

func (m *permanentErrClient) OpenStream(_ context.Context, _, _ string) (api.StreamWriter, error) {
	return nil, errors.New("not implemented")
}

func (m *permanentErrClient) Close() error { return nil }

// TestStore_PermanentErrorsAreNotRetried asserts the four permanent storage
// sentinels short-circuit retryclient.Store after exactly one attempt, and that
// the returned error still satisfies errors.Is against the bare sentinel
// (retry.Permanent unwraps, so callers' type checks are preserved). ErrFileTooLarge
// and ErrTooManyLines are produced by the inner client's own limit enforcement;
// ErrFileExists by the conditional-write path; os.ErrNotExist is included for
// symmetry with Retrieve/Delete even though Store doesn't normally return it.
func TestStore_PermanentErrorsAreNotRetried(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"ErrFileExists", api.ErrFileExists},
		{"ErrFileTooLarge", api.ErrFileTooLarge},
		{"ErrTooManyLines", api.ErrTooManyLines},
		{"ErrNotExist", os.ErrNotExist},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &permanentErrClient{storeErr: tc.err}
			c := New(mock, retryCfg(), "test")

			_, err := c.Store(context.Background(), "f.txt", "folder", 0, 0, bytes.NewReader([]byte("data")))
			if !errors.Is(err, tc.err) {
				t.Fatalf("expected errors.Is(%v) to match, got %v", tc.err, err)
			}
			if mock.storeCalls != 1 {
				t.Fatalf("permanent %v must not retry: expected 1 store call, got %d", tc.err, mock.storeCalls)
			}
		})
	}
}

// TestStore_WrappedPermanentErrorsAreNotRetried pins the classification for
// errors shaped the way every backend produces them: the fs, s3, and gcs
// clients wrap the sentinel with key context (fmt.Errorf("%w: %s", ...))
// rather than returning the bare sentinel. Each wrapped form must
// short-circuit retry the same way the bare sentinel does.
func TestStore_WrappedPermanentErrorsAreNotRetried(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{"wrapped ErrFileExists (s3/fs/gcs duplicate Store)", fmt.Errorf("%w: %s", api.ErrFileExists, "folder/f.txt")},
		{"wrapped ErrFileTooLarge (s3/gcs size limit)", fmt.Errorf("%w: %s", api.ErrFileTooLarge, "folder/f.txt")},
		{"wrapped ErrTooManyLines (s3/gcs line limit)", fmt.Errorf("%w: %s", api.ErrTooManyLines, "folder/f.txt")},
		{"wrapped ErrNotExist (gcs missing object on Retrieve)", fmt.Errorf("%w: %s", os.ErrNotExist, "folder/f.txt")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &permanentErrClient{storeErr: tc.err}
			c := New(mock, retryCfg(), "test")

			_, err := c.Store(context.Background(), "f.txt", "folder", 0, 0, bytes.NewReader([]byte("data")))
			if !errors.Is(err, tc.err) {
				t.Fatalf("expected errors.Is to see through the wrap to %v, got %v", tc.err, err)
			}
			if mock.storeCalls != 1 {
				t.Fatalf("wrapped permanent %v must not retry: expected 1 store call, got %d", tc.err, mock.storeCalls)
			}
		})
	}
}

// TestRetrieve_PermanentErrorsAreNotRetried asserts a missing object (the only
// permanent Retrieve sentinel across all backends: fs/S3/GCS return os.ErrNotExist
// for a missing object/bucket) short-circuits retryclient.Retrieve after one attempt.
func TestRetrieve_PermanentErrorsAreNotRetried(t *testing.T) {
	mock := &permanentErrClient{retrieveErr: os.ErrNotExist}
	c := New(mock, retryCfg(), "test")

	_, _, err := c.Retrieve(context.Background(), "f.txt", "folder")
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected errors.Is(os.ErrNotExist) to match, got %v", err)
	}
	if mock.retrCalls != 1 {
		t.Fatalf("permanent os.ErrNotExist must not retry retrieve: expected 1 call, got %d", mock.retrCalls)
	}
}

// TestDelete_PermanentErrorsAreNotRetried asserts a missing object/bucket
// (os.ErrNotExist) short-circuits retryclient.Delete after one attempt. S3 returns
// os.ErrNotExist only for a missing bucket (object DELETE is idempotent → nil),
// but the sentinel is the same and the classification is identical.
func TestDelete_PermanentErrorsAreNotRetried(t *testing.T) {
	mock := &permanentErrClient{deleteErr: os.ErrNotExist}
	c := New(mock, retryCfg(), "test")

	err := c.Delete(context.Background(), "f.txt", "folder")
	if !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected errors.Is(os.ErrNotExist) to match, got %v", err)
	}
	if mock.delCalls != 1 {
		t.Fatalf("permanent os.ErrNotExist must not retry delete: expected 1 call, got %d", mock.delCalls)
	}
}

func TestRetrieve_SucceedsAfterRetry(t *testing.T) {
	mock := &mockFilesClient{failUntil: 1}
	c := New(mock, retryCfg(), "test")

	rc, meta, err := c.Retrieve(context.Background(), "f.txt", "folder")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer rc.Close()
	if meta.Size != 4 {
		t.Fatalf("expected size 4, got %d", meta.Size)
	}
	if mock.retrieveCalls != 2 {
		t.Fatalf("expected 2 retrieve calls, got %d", mock.retrieveCalls)
	}
}

func TestDelete_SucceedsAfterRetry(t *testing.T) {
	mock := &mockFilesClient{failUntil: 2}
	c := New(mock, retryCfg(), "test")

	err := c.Delete(context.Background(), "f.txt", "folder")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mock.deleteCalls != 3 {
		t.Fatalf("expected 3 delete calls, got %d", mock.deleteCalls)
	}
}

func TestDeletePrefix_SucceedsAfterRetry(t *testing.T) {
	mock := &mockFilesClient{failUntil: 2}
	c := New(mock, retryCfg(), "test")

	deleted, err := c.DeletePrefix(context.Background(), "folder", "results/job-1/")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if mock.deletePrefixCalls != 3 {
		t.Fatalf("expected 3 delete prefix calls, got %d", mock.deletePrefixCalls)
	}
	if deleted != 2 {
		t.Fatalf("expected 2 deleted files, got %d", deleted)
	}
}

type scriptedDeletePrefixClient struct {
	api.BatchFilesClient
	calls, retryDeleted int
	transient, retryErr error
}

func (s *scriptedDeletePrefixClient) DeletePrefix(context.Context, string, string) (int, error) {
	s.calls++
	if s.calls == 1 {
		return 1, s.transient
	}
	return s.retryDeleted, s.retryErr
}

func TestDeletePrefix_AccumulatesPartialCount(t *testing.T) {
	transient := errors.New("transient partial delete failure")
	for _, tc := range []struct {
		name                                 string
		retryErr                             error
		retryDeleted, wantDeleted, wantCalls int
	}{
		{"recovery", nil, 1, 2, 2},
		{"exhaustion", transient, 0, 1, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := &scriptedDeletePrefixClient{transient: transient, retryDeleted: tc.retryDeleted, retryErr: tc.retryErr}
			deleted, err := New(mock, retryCfg(), "test").DeletePrefix(t.Context(), "folder", "results/job-1/")
			if deleted != tc.wantDeleted || !errors.Is(err, tc.retryErr) || mock.calls != tc.wantCalls {
				t.Fatalf("deleted=%d err=%v calls=%d, want %d %v %d", deleted, err, mock.calls, tc.wantDeleted, tc.retryErr, tc.wantCalls)
			}
		})
	}
}

func metricsCtx() context.Context {
	return context.Background()
}

func counterValue(t *testing.T, name string, wantLabels map[string]string) float64 {
	t.Helper()

	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error: %v", err)
	}

	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if hasLabels(m, wantLabels) {
				return m.GetCounter().GetValue()
			}
		}
	}

	t.Fatalf("metric %q with labels %v not found", name, wantLabels)
	return 0
}

func counterValueOrZero(t *testing.T, name string, wantLabels map[string]string) float64 {
	t.Helper()

	mfs, err := prometheus.DefaultGatherer.Gather()
	if err != nil {
		t.Fatalf("Gather() error: %v", err)
	}

	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			if hasLabels(m, wantLabels) {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

func hasLabels(m *dto.Metric, wantLabels map[string]string) bool {
	if len(m.GetLabel()) != len(wantLabels) {
		return false
	}
	for _, lp := range m.GetLabel() {
		wantValue, ok := wantLabels[lp.GetName()]
		if !ok || lp.GetValue() != wantValue {
			return false
		}
	}
	return true
}

func TestMetrics_RetriesAndSuccessRecorded(t *testing.T) {
	operationsTotal.Reset()

	mock := &mockFilesClient{failUntil: 2}
	c := New(mock, retryCfg(), "test")

	_, err := c.Store(metricsCtx(), "f.txt", "folder", 0, 0, bytes.NewReader([]byte("data")))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	retries := counterValue(t, "file_storage_operations_total", map[string]string{
		"operation": "store",
		"component": "test",
		"status":    "retry",
	})
	if retries != 2 {
		t.Fatalf("file_storage_operations_total{store,retry} = %v, want 2", retries)
	}

	success := counterValue(t, "file_storage_operations_total", map[string]string{
		"operation": "store",
		"component": "test",
		"status":    "success",
	})
	if success != 1 {
		t.Fatalf("file_storage_operations_total{store,success} = %v, want 1", success)
	}
}

func TestMetrics_ExhaustedRecorded(t *testing.T) {
	operationsTotal.Reset()

	mock := &mockFilesClient{failUntil: 10}
	c := New(mock, retryCfg(), "test")

	_, err := c.Store(metricsCtx(), "f.txt", "folder", 0, 0, bytes.NewReader([]byte("data")))
	if err == nil {
		t.Fatal("expected error")
	}

	retries := counterValue(t, "file_storage_operations_total", map[string]string{
		"operation": "store",
		"component": "test",
		"status":    "retry",
	})
	if retries != 3 {
		t.Fatalf("file_storage_operations_total{store,retry} = %v, want 3", retries)
	}

	exhausted := counterValue(t, "file_storage_operations_total", map[string]string{
		"operation": "store",
		"component": "test",
		"status":    "exhausted",
	})
	if exhausted != 1 {
		t.Fatalf("file_storage_operations_total{store,exhausted} = %v, want 1", exhausted)
	}
}

func TestMetrics_SeekFailureDoesNotRecordExhausted(t *testing.T) {
	operationsTotal.Reset()

	mock := &mockFilesClient{failUntil: 1}
	c := New(mock, retryCfg(), "test")

	reader := &failingSeekerReader{data: []byte("data")}
	_, err := c.Store(metricsCtx(), "f.txt", "folder", 0, 0, reader)
	if err == nil {
		t.Fatal("expected error")
	}

	exhausted := counterValueOrZero(t, "file_storage_operations_total", map[string]string{
		"operation": "store",
		"component": "test",
		"status":    "exhausted",
	})
	if exhausted != 0 {
		t.Fatalf("file_storage_operations_total{store,exhausted} = %v, want 0 (permanent error should not count as exhausted)", exhausted)
	}
}

func TestMetrics_DeleteRetries(t *testing.T) {
	operationsTotal.Reset()

	mock := &mockFilesClient{failUntil: 1}
	c := New(mock, retryCfg(), "test")

	err := c.Delete(metricsCtx(), "f.txt", "folder")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	retries := counterValue(t, "file_storage_operations_total", map[string]string{
		"operation": "delete",
		"component": "test",
		"status":    "retry",
	})
	if retries != 1 {
		t.Fatalf("file_storage_operations_total{delete,retry} = %v, want 1", retries)
	}

	success := counterValue(t, "file_storage_operations_total", map[string]string{
		"operation": "delete",
		"component": "test",
		"status":    "success",
	})
	if success != 1 {
		t.Fatalf("file_storage_operations_total{delete,success} = %v, want 1", success)
	}
}

func TestOpenStream_PassesThrough(t *testing.T) {
	mock := &mockFilesClient{}
	c := New(mock, retryCfg(), "test")

	// Streams cannot be replayed, so OpenStream must forward directly:
	// the inner client's error surfaces without any retry attempts.
	_, err := c.OpenStream(context.Background(), "out.jsonl", "folder")
	if err == nil || err.Error() != "not implemented" {
		t.Fatalf("expected the inner error, got %v", err)
	}
	if mock.storeCalls != 0 {
		t.Errorf("store calls = %d, want 0", mock.storeCalls)
	}
}
