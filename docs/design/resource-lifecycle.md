# Resource Lifecycle

This document describes how each type of object in the batch gateway is created and deleted,
following the [OpenAI Batch API](https://platform.openai.com/docs/api-reference/batch) behavior.

## Batch

- **Creation:** Created when the user calls `POST /v1/batches`. Exists in database only, no physical files.
- **Deletion:** Never deleted — retained for audit and history. OpenAI does not expose a `DELETE /batches` endpoint either.

## Temporary request results

The processor can write rejected lines under `<tenant>/results/<batchID>/`
before activation. It also checkpoints individual responses there during
execution. At startup and dequeue the processor checks the owner, epoch and
resumable flag against its claim. Only a successful fenced terminal write
allows it to delete this prefix. A displaced processor removes only local
artifacts and leaves the successor's checkpoints intact.

If cleanup fails or the processor stops after the commit, `batch-gc` lists
tenant folders and their immediate `results/` subdirectories. It looks up only
those batch IDs and purges results for terminal batches in the matching
tenant. Missing rows and unknown statuses leave the objects untouched.

`batch-gc` always retains API batch rows (`expiry = 0`), so later cycles
rediscover any surviving `results/<batchID>/` prefix.

For expired batches (`expiry > 0`), `batch-gc` keeps the row for retry when
`DeletePrefix` returns an error. Row deletion proceeds if the tenant ID
cannot be mapped to a folder or if `DeletePrefix` returns `nil` after a
partial deletion. The S3 backend currently logs per-key errors in HTTP 200
`DeleteObjects` responses and returns `nil`.

The published output and error files have their own expiration rules.

## Batch Event

- **Creation:** Created by batch gateway service. Exists in events queue.
- **Deletion:** Automatically deleted after the TTL expires (default: **30 days**, configurable via `batch_event_ttl_seconds`).

## Input File

- **Creation:** Created when the user calls `POST /v1/files` with `purpose=batch`.
- **Deletion:** Deleted by two triggers, both resulting in a full deletion (physical file + database record):
  - **User** calls `DELETE /v1/files/{file_id}` — deleted immediately.
  - **Cleanup service** removes the file on expiration.

    Expiration is resolved in this order:
    1) User-provided `expires_after` when calling `POST /v1/files` (`seconds` must be between **3600 (1 hour)** and **2592000 (30 days)**):
      ```
      -F expires_after[anchor]="created_at"
      -F expires_after[seconds]=86400
      ```
    2) Otherwise, falls back to configuration `default_file_expiration_seconds` (default: **90 days**).

    Deletion Rules:
    - If expiration **> 0**, the **cleanup service** deletes the input file after that many seconds.
    - If expiration **<= 0**, input files are **never deleted**.

## Output File and Error File

- **Creation:** Created by the batch processor after a batch job completes. If a batch is cancelled, **partial results** from requests that completed before cancellation are also written to the output file.
- **Deletion:** Deleted by two triggers, both resulting in a full deletion (physical file + database record):
  - **User** calls `DELETE /v1/files/{file_id}` — deleted immediately.
  - **Cleanup service** removes the file on expiration.

    Expiration is resolved in this order:
    1) User-provided `output_expires_after` when creating the batch via `POST /v1/batches` (`anchor` is the output/error file creation time, not the batch creation time; `seconds` must be between **3600 (1 hour)** and **2592000 (30 days)**):
      ```json
      "output_expires_after": {
          "anchor": "created_at",
          "seconds": 3600
      }
      ```
    2) Otherwise, falls back to configuration `default_output_expiration_seconds` (default: **90 days**).

    Deletion Rules:
    - If expiration **> 0**, the **cleanup service** deletes the output and error file after that many seconds.
    - If expiration **<= 0**, output and error files are **never deleted**.
