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

// Package retryclient wraps a BatchFilesClient with retry logic.
package retryclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/uuid"
	"github.com/llm-d/llm-d-batch-gateway/internal/files_store/api"
	fsio "github.com/llm-d/llm-d-batch-gateway/internal/files_store/io"
	ucom "github.com/llm-d/llm-d-batch-gateway/internal/util/com"
	"github.com/llm-d/llm-d-batch-gateway/internal/util/retry"
)

// isPermanent reports whether err is a non-retryable error: a missing object
// (os.ErrNotExist) or one of the storage sentinels (ErrFileExists,
// ErrFileTooLarge, ErrTooManyLines) that a retry can never resolve. The wrapped
// error is passed to retry.Permanent so retry.Do short-circuits on it; retry.Permanent
// Unwraps, so callers' errors.Is checks against the bare sentinel still match.
func isPermanent(err error) bool {
	return err != nil &&
		(errors.Is(err, os.ErrNotExist) ||
			errors.Is(err, api.ErrFileExists) ||
			errors.Is(err, api.ErrFileTooLarge) ||
			errors.Is(err, api.ErrTooManyLines))
}

// Client wraps a BatchFilesClient and retries transient errors.
type Client struct {
	inner     api.BatchFilesClient
	cfg       retry.Config
	component ucom.Component
}

var _ api.BatchFilesClient = (*Client)(nil)

const stagingCleanupTimeout = 30 * time.Second

// New creates a retry-wrapping Client.
// component identifies the caller (e.g. "processor", "apiserver", "garbage-collector") for metrics.
// Callers should only wrap when cfg.MaxRetries > 0; with MaxRetries == 0
// retry.Do still calls fn exactly once, so there is no functional difference
// but an unnecessary layer of indirection.
func New(inner api.BatchFilesClient, cfg retry.Config, component ucom.Component) *Client {
	InitMetrics()
	return &Client{inner: inner, cfg: cfg, component: component}
}

func (c *Client) Store(ctx context.Context, fileName, folderName string, fileSizeLimit, lineNumLimit int64, reader io.Reader) (
	*api.BatchFileMetadata, error,
) {
	// Seekable readers can be rewound directly. Other readers are staged first
	// so the final Store has replayable bytes for every retry.
	rs, seekable := reader.(io.ReadSeeker)
	if !seekable {
		return c.storeNonSeekable(ctx, fileName, folderName, fileSizeLimit, lineNumLimit, reader)
	}

	var meta *api.BatchFileMetadata
	attempts, err := retry.Do(ctx, &c.cfg, func(attempt int) error {
		if attempt > 1 {
			recordRetry("store", c.component)
			logr.FromContextOrDiscard(ctx).Info("Retrying file store",
				"file", fileName, "attempt", attempt, "maxRetries", c.cfg.MaxRetries)
			// Seek failure means the reader cannot be rewound, so subsequent
			// Store attempts would send partial/empty data. Abort immediately.
			if _, seekErr := rs.Seek(0, io.SeekStart); seekErr != nil {
				return retry.Permanent(fmt.Errorf("seek failed: %w", seekErr))
			}
		}

		var storeErr error
		meta, storeErr = c.inner.Store(ctx, fileName, folderName, fileSizeLimit, lineNumLimit, rs)
		// Don't retry permanent storage errors: a missing/already-existing object
		// or a file that exceeds a size/line limit won't succeed on a second attempt
		// (the same reader produces the same bytes), so re-seeking and re-uploading is
		// wasted work. Keep the bare sentinel so callers' errors.Is checks match.
		if isPermanent(storeErr) {
			return retry.Permanent(storeErr)
		}
		return storeErr
	})
	if err != nil {
		if attempts > c.cfg.MaxRetries {
			recordExhausted("store", c.component)
		}
	} else {
		recordSuccess("store", c.component)
	}
	return meta, err
}

func (c *Client) storeNonSeekable(ctx context.Context, fileName, folderName string, fileSizeLimit, lineNumLimit int64, reader io.Reader) (
	*api.BatchFileMetadata, error,
) {
	writer, err := c.OpenStagedStream(ctx, fileName, folderName, fileSizeLimit, lineNumLimit)
	if err != nil {
		return nil, err
	}
	countingReader := &fsio.LimitedCountingReader{
		Reader:    reader,
		SizeLimit: fileSizeLimit,
		LineLimit: lineNumLimit,
	}
	if _, err := io.Copy(writer, countingReader); err != nil {
		if abortErr := writer.Abort(ctx); abortErr != nil {
			return nil, errors.Join(err, fmt.Errorf("abort stream: %w", abortErr))
		}
		return nil, err
	}
	return writer.Commit(ctx)
}

func (c *Client) Retrieve(ctx context.Context, fileName, folderName string) (io.ReadCloser, *api.BatchFileMetadata, error) {
	var (
		rc   io.ReadCloser
		meta *api.BatchFileMetadata
	)
	attempts, err := retry.Do(ctx, &c.cfg, func(attempt int) error {
		if attempt > 1 {
			if rc != nil {
				_ = rc.Close()
			}
			recordRetry("retrieve", c.component)
			logr.FromContextOrDiscard(ctx).Info("Retrying file retrieve",
				"file", fileName, "attempt", attempt, "maxRetries", c.cfg.MaxRetries)
		}

		var retrieveErr error
		rc, meta, retrieveErr = c.inner.Retrieve(ctx, fileName, folderName)
		// A missing object (os.ErrNotExist) is permanent: a retry would just get
		// another 404. Only transient errors (network blips, throttling) retry.
		if isPermanent(retrieveErr) {
			return retry.Permanent(retrieveErr)
		}
		return retrieveErr
	})
	if err != nil {
		if attempts > c.cfg.MaxRetries {
			recordExhausted("retrieve", c.component)
		}
	} else {
		recordSuccess("retrieve", c.component)
	}
	return rc, meta, err
}

// OpenStream passes through without retrying: a stream cannot be rewound,
// so a failed attempt cannot be replayed with the same data.
func (c *Client) OpenStream(ctx context.Context, fileName, folderName string) (api.StreamWriter, error) {
	return c.inner.OpenStream(ctx, fileName, folderName)
}

// OpenStagedStream writes non-seekable input through a private staging object,
// then retries the final Store by reopening the staged bytes on every attempt.
func (c *Client) OpenStagedStream(ctx context.Context, fileName, folderName string, fileSizeLimit, lineNumLimit int64) (api.StreamWriter, error) {
	stagingName := ".upload-" + uuid.NewString()

	var writer api.StreamWriter
	attempts, err := retry.Do(ctx, &c.cfg, func(attempt int) error {
		if attempt > 1 {
			recordRetry("open_stream", c.component)
			logr.FromContextOrDiscard(ctx).Info("Retrying file stream open",
				"file", stagingName, "attempt", attempt, "maxRetries", c.cfg.MaxRetries)
		}

		var openErr error
		writer, openErr = c.inner.OpenStream(ctx, stagingName, folderName)
		if isPermanent(openErr) {
			return retry.Permanent(openErr)
		}
		return openErr
	})
	if err != nil {
		if attempts > c.cfg.MaxRetries {
			recordExhausted("open_stream", c.component)
		}
		return nil, err
	}

	return &stagedStreamWriter{
		client:        c,
		inner:         writer,
		fileName:      fileName,
		folderName:    folderName,
		stagingName:   stagingName,
		fileSizeLimit: fileSizeLimit,
		lineNumLimit:  lineNumLimit,
	}, nil
}

type stagedStreamWriter struct {
	client        *Client
	inner         api.StreamWriter
	fileName      string
	folderName    string
	stagingName   string
	fileSizeLimit int64
	lineNumLimit  int64
	finished      bool
}

var _ api.StreamWriter = (*stagedStreamWriter)(nil)

func (w *stagedStreamWriter) Write(p []byte) (int, error) {
	if w.finished {
		return 0, errors.New("stream already finished")
	}
	return w.inner.Write(p)
}

func (w *stagedStreamWriter) Commit(ctx context.Context) (*api.BatchFileMetadata, error) {
	if w.finished {
		return nil, errors.New("stream already finished")
	}
	w.finished = true

	if _, err := w.inner.Commit(ctx); err != nil {
		w.deleteStaging(ctx)
		return nil, err
	}

	var meta *api.BatchFileMetadata
	attempts, err := retry.Do(ctx, &w.client.cfg, func(attempt int) error {
		if attempt > 1 {
			recordRetry("store", w.client.component)
			logr.FromContextOrDiscard(ctx).Info("Retrying file store",
				"file", w.fileName, "attempt", attempt, "maxRetries", w.client.cfg.MaxRetries)
		}

		reader, _, retrieveErr := w.client.inner.Retrieve(ctx, w.stagingName, w.folderName)
		if retrieveErr != nil {
			if isPermanent(retrieveErr) {
				return retry.Permanent(retrieveErr)
			}
			return retrieveErr
		}

		var storeErr error
		meta, storeErr = w.client.inner.Store(ctx, w.fileName, w.folderName, w.fileSizeLimit, w.lineNumLimit, reader)
		_ = reader.Close()
		if isPermanent(storeErr) {
			return retry.Permanent(storeErr)
		}
		return storeErr
	})
	w.deleteStaging(ctx)
	if err != nil {
		if attempts > w.client.cfg.MaxRetries {
			recordExhausted("store", w.client.component)
		}
		return nil, err
	}
	recordSuccess("store", w.client.component)
	return meta, nil
}

func (w *stagedStreamWriter) Abort(ctx context.Context) error {
	if w.finished {
		return nil
	}
	w.finished = true
	return w.inner.Abort(ctx)
}

func (w *stagedStreamWriter) deleteStaging(ctx context.Context) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stagingCleanupTimeout)
	defer cancel()

	if err := w.client.Delete(cleanupCtx, w.stagingName, w.folderName); err != nil && !errors.Is(err, os.ErrNotExist) {
		logr.FromContextOrDiscard(ctx).Error(err, "Failed to delete upload staging file",
			"file", w.stagingName, "folder", w.folderName)
	}
}

func (c *Client) Delete(ctx context.Context, fileName, folderName string) error {
	attempts, err := retry.Do(ctx, &c.cfg, func(attempt int) error {
		if attempt > 1 {
			recordRetry("delete", c.component)
			logr.FromContextOrDiscard(ctx).Info("Retrying file delete",
				"file", fileName, "attempt", attempt, "maxRetries", c.cfg.MaxRetries)
		}
		err := c.inner.Delete(ctx, fileName, folderName)
		// Deleting a missing object (fs/GCS) or a missing bucket (S3) returns
		// os.ErrNotExist, which is permanent — a retry can't make the object appear.
		if isPermanent(err) {
			return retry.Permanent(err)
		}
		return err
	})
	if err != nil {
		if attempts > c.cfg.MaxRetries {
			recordExhausted("delete", c.component)
		}
	} else {
		recordSuccess("delete", c.component)
	}
	return err
}

// Replaying a listing could repeat callbacks that already succeeded. The
// collector retries discovery on the next cycle.
func (c *Client) WalkPrefixes(ctx context.Context, prefix string, visit func(string) error) error {
	return c.inner.WalkPrefixes(ctx, prefix, visit)
}

func (c *Client) DeletePrefix(ctx context.Context, folderName, prefix string) (int, error) {
	var deleted int
	attempts, err := retry.Do(ctx, &c.cfg, func(attempt int) error {
		if attempt > 1 {
			recordRetry("delete_prefix", c.component)
			logr.FromContextOrDiscard(ctx).Info("Retrying file delete prefix",
				"prefix", prefix, "attempt", attempt, "maxRetries", c.cfg.MaxRetries)
		}
		var delErr error
		deleted, delErr = c.inner.DeletePrefix(ctx, folderName, prefix)
		return delErr
	})
	if err != nil {
		if attempts > c.cfg.MaxRetries {
			recordExhausted("delete_prefix", c.component)
		}
	} else {
		recordSuccess("delete_prefix", c.component)
	}
	return deleted, err
}

func (c *Client) Close() error {
	return c.inner.Close()
}
