# praxis-batch-filters

Praxis filters that serve the OpenAI Files and Batch APIs from the batch
gateway core services:

| Filter | Routes |
|---|---|
| `batch_gateway_files` | `/v1/files`, `/v1/files/{file_id}`, `/v1/files/{file_id}/content` |
| `batch_gateway_batches` | `/v1/batches`, `/v1/batches/{batch_id}`, `/v1/batches/{batch_id}/cancel` |

praxis-ai reserves the name `openai_files` for its own Files filter (it
defines the filter but does not register it at the pinned revision), and
praxis panics at startup when two filters share a name. That is why these
filters use the `batch_gateway_` prefix.

The filters serve HTTP only. A `batch-gateway` process with the roles
`worker` and `gc` must run alongside them against the same Postgres database,
tables and byte store. That process ingests and dispatches batches, finalizes
them, and removes expired files.

The filters run no DDL. Run `batch-gateway migrate` with the same `postgres`,
`files.table` and `batches.table` settings before they serve and before each
upgrade; until then every request gets a 503 and praxis logs `run
batch-gateway migrate`. The filters accept a schema newer than they support
while every newer migration is compatible (see `docs/operations.md`, Schema
migrations).

## Building praxis-ai with this crate

praxis-ai finds filter crates at build time: every dependency of its server
crate that carries `[package.metadata.praxis-filters]` gets its
`register_filters` called. To build it with this crate:

1. Copy a praxis-ai checkout into a writable directory.
2. Pin every `https://github.com/praxis-proxy/praxis` dependency in the
   praxis-ai root `Cargo.toml` to the `rev` this workspace uses for
   `praxis-filter`. If both sides do not resolve to the same praxis source,
   cargo builds two copies of `praxis-filter`, and the registry types do not
   match.
3. Add the crate to `[dependencies]` in praxis-ai `server/Cargo.toml`:
   `praxis-batch-filters = { path = "<this directory>" }`.
4. `cargo build -p praxis-ai-proxy --bin praxis-ai`.

`tests/praxis-ai.sh build` runs these steps in `target/praxis-ai`.
`just praxis-e2e` builds the binary and runs `tests/praxis_e2e.rs` against
it, over a Postgres container. `just praxis-serve` serves the filters on
`127.0.0.1:18280` with the praxis admin listener on `0.0.0.0:18281` (for local
testing only), so `just diff-up-praxis` and `just difftest-praxis` can compare
them with the Go gateway, metrics included.

The crate depends on the `metrics` crate at the version praxis uses (0.24).
Both must resolve to one copy in the praxis-ai build, or the filters record
into a different recorder than the one praxis serves; `cargo tree -d` in the
praxis-ai checkout lists no second `metrics`.

## Metrics

The filters record the API server families of the standalone binary
(`http_requests_total`, `http_request_duration_seconds`,
`http_requests_in_flight`, `file_storage_operations_total` with
`component="apiserver"`, and the upload, download and default-tenant
counters) through the `metrics` facade. The facade's recorder is
process-global by design and belongs to praxis: praxis installs it when
`admin.metrics_address` (or `admin.address`) is set and serves it at
`/metrics` on the admin metrics address. This crate installs no recorder and
holds no statics; without a praxis recorder the calls are no-ops.

`http_request_duration_seconds` renders as a summary, not a histogram:
praxis's recorder sets buckets only for its own body-size histograms and only
the code installing a recorder can set them. `docs/metrics.md` lists this and
the other differences from the standalone binary, and the praxis-side change
that restores the buckets.

## Configuration

Each filter entry takes the `api` request limits (`request_timeout`,
`max_json_body_bytes`) and the `tenancy`, `postgres`, `store`, `files`,
`batches` and `sealing` sections of the `batch-gateway` configuration file,
with the same keys and defaults: both read them through the
`batch-gateway-config` crate. See `examples/praxis.yaml`. Praxis has no
environment substitution, so `BATCH_GATEWAY_POSTGRES_URL`,
`BATCH_GATEWAY_S3_SECRET_ACCESS_KEY`, `BATCH_GATEWAY_S3_SESSION_TOKEN` and
`BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY` (or their `_FILE` forms) replace the
matching settings, as they do in the binary.

In the default header mode, unless `tenancy.default_tenant` is set, every request must carry the shared
proxy token in `tenancy.proxy_token_header` (default `X-Gateway-Token`), the
token the authenticating proxy adds, or it gets a 401. The token comes only
from `BATCH_GATEWAY_PROXY_TOKEN` or `BATCH_GATEWAY_PROXY_TOKEN_FILE`; the
filters refuse to load without it.

The services start on the first request rather than when the configuration
loads, because praxis builds filters before its runtime exists. While Postgres
or the byte store cannot be reached, requests get a 503 `server_error`, and
the next start is attempted after 5 seconds. Filters of one praxis process
whose service settings are equal share one pool, byte store and set of
services. These are the `postgres`, `store`, `files`, `batches` and `sealing`
sections, plus `batch_quota`. A configuration reload keeps them when these settings are unchanged.
When the sections change, the reload builds new services.

- Give each filter a `path_prefix` condition (`/v1/files`, `/v1/batches`).
  Otherwise praxis buffers the body of every request on the chain, whatever
  its route, before the filters run.
- Put the filters in a top-level chain, not a branch chain. Branch chains
  never get a buffered body.
- Put praxis `request_id` before the filters. The filters stamp the id it
  resolved, client-supplied or generated, in `x-request-id` on their
  responses themselves: praxis echoes only a client-supplied id.
- Put praxis `trace_context` before the filters so a created batch joins the
  client's trace. The batch filter stores the hop context that filter queued
  (the client's trace id, and a span id praxis generated); without it, the
  request's own valid `traceparent` and `tracestate`. The worker parents its
  `process-batch` span on the stored context. Because the filters answer the
  request, praxis never sends the hop upstream, and its span is in the trace
  only if praxis exports its own spans.
- In header mode, do not put the praxis-ai `state_owner` filter before these
  filters: it strips the identity headers they need. Policy mode reads the
  authenticated identity directly; it does not require `state_owner`.
- Raise `body_limits.max_request_bytes` and `body_limits.max_buffer_bytes`
  to `files.max_file_bytes + files.max_form_overhead_bytes`, and raise
  `body_limits.max_response_bytes` to the largest file served. The praxis
  defaults are 10 MiB, 64 MiB and 10 MiB.

## Differences from the standalone server

| | standalone (`batch-gateway`) | embedded (praxis) |
|---|---|---|
| Upload body | streamed to the byte store as it arrives | buffered whole in memory (`StreamBuffer`), then parsed with `multer` and written to the byte store |
| Body over the limit | 413 OpenAI error envelope | praxis 413 `{"error":"request body too large"}`, without `x-request-id` |
| Download | `content-length` | chunked, no `content-length`; cut at `body_limits.max_response_bytes` |
| Unknown route | 404 OpenAI envelope | passed down the chain; the configuration picks the answer |
| Known path, wrong method | 405 with `Allow` | same |
| `x-request-id` | generated or echoed | stamped by the filters with the id praxis `request_id` resolved (client-supplied or generated); without that filter, the request id praxis tracks, if any |
| Owner | trusted tenant header and proxy token | same by default; optional verified policy identity |
| Security headers | `X-Content-Type-Options`, `X-Frame-Options`, `X-XSS-Protection` on every response | same, on every response the filters answer |
| Stored trace parent | the API's `POST /v1/batches` span | the hop span of praxis `trace_context`, else the client's span |
| `/health` | served | not served; praxis has `/healthy` and `/ready` on its admin address |
| Metrics | `/metrics` on the observability listener, own registry | praxis admin `/metrics`, praxis recorder; duration is a summary; praxis 413s not counted |

## Policy identity and batch quotas

The optional `policy_identity` setting reads Praxis’s authenticated identity extension;
`batch_quota` reserves a per-tenant token estimate atomically with batch creation. Terminal
worker writes settle it in PostgreSQL, even with the API stopped. See the
[complete deployment and recovery guide](../../deploy/guides/praxis-quota/README.md).
