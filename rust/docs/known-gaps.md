# Known gaps

What the Rust batch gateway does not do, has not been shown to do, or does differently from the
Go gateway. Each item says what happens and, where there is one, the workaround.
[upstream-proposals.md](upstream-proposals.md) lists the changes in llm-d-async and praxis that
would close some of them.

## Not supported

- **Upstream wire-type adoption.** The producer still maintains local wire types and transport
  code. [Async RFC #635](https://github.com/llm-d/llm-d-async/issues/635) and
  [draft PR #636](https://github.com/llm-d/llm-d-async/pull/636) establish the proposed shared
  contract; integrating it remains follow-up work. See the
  [adoption notes](upstream-proposals.md#shared-wire-schema-and-upstream-rust-client).

- **Redis Sentinel and Redis Cluster.** The Redis producer talks to one standalone server.
  Use a standalone Redis or Valkey, or the `sql` transport.
- **Synchronous dispatch.** Every line goes through llm-d-async; there is no path that calls the
  inference gateway directly, as the Go processor's default `sync` mode does
  ([batch-dispatcher-queue-design.md](../../docs/design/batch-dispatcher-queue-design.md)). An
  llm-d-async processor and its broker are always required.
- **ML-KEM sealing.** `ml-kem-768` and `ml-kem-1024` keys are read and validated, then refused
  at startup, until the `openssl` crate exposes `EVP_PKEY_encapsulate` and
  `EVP_PKEY_decapsulate`. The usable `kem` algorithm is ECDH P-384, which is not post-quantum.
  Use `symmetric` (AES-256-GCM under HKDF-SHA-256) for post-quantum protection at rest.
- **Origin authentication under `kem`.** Anyone who can write the batches table and knows the
  public key can replace sealed headers with ones that open. The worker still forwards only
  allowlisted headers. Use `symmetric` where database writers are not trusted.
- **Online migration to Go.** Stored state requires the explicit, drained maintenance-window
  [Go/Rust transfer](runbooks/go-rollback.md). A raw image swap, moving in-flight work and
  zero-downtime cross-language cutover are unsupported. Local PostgreSQL/filesystem round trips
  are tested; cloud stores and a real deployment still need qualification.
- **Schema migrations.** There are no down migrations: rolling back past a breaking migration
  means restoring the database. The guard against a breaking change marked compatible is a
  word-level lint plus review (`operations.md`, Writing a migration); it misses semantic
  changes. A files or batches table cannot be shared between two pairs of tables. Adoption
  covers only the schema versions earlier builds wrote (files 1 and 2, batches 1 to 3, worker
  tables 1 and 2). Writes to the files table from outside the gateway leave the usage ledger
  stale until it is rebuilt (`operations.md`, Storage quota ledger).
- **TLS certificate reload.** Certificates and keys are read at startup; a renewed certificate
  takes a restart.
- **HTTP/2 idle timeout.** An HTTP/2 connection whose client answers keep-alive pings stays
  open indefinitely. `connections.max_connections` bounds how many such connections a listener
  holds.
- **`process_*` metrics and queue depth.** The process collector is not enabled and the
  gateway does not export llm-d-async queue depth. Use container metrics and llm-d-async's
  own metrics. Durable progress and cleanup alerts ship with the Rust chart
  ([metrics.md](metrics.md#dashboards-and-alerts)).
- **`x-llm-d-slo-ttft-ms` and other SLO headers.** The worker does not send them. A remaining-time
  value computed at dispatch goes stale while the line waits in llm-d-async, so the endpoint
  picker's `slo-deadline` ordering would see deadlines later than the real ones. Go sends
  `x-slo-ttft-ms`. Batch lines are ordered by the objective's band and the fairness policy only.
- **Signed GCS URLs in some forms.** Only the audio endpoints take one, in `body.file`; image edits
  do not, as in Go. A URL lives at most seven days, so a longer completion window cannot use one,
  and `gcloud storage sign-url` output is refused until `<bucket>.storage.googleapis.com` is in
  both host lists ([operations.md](operations.md#media-references)). The worker does not fetch or
  check the object when it reads the input: a missing or unreadable one fails its line at dispatch.
- **Baggage.** `baggage` is never propagated and cannot be allowlisted as a pass-through header;
  it may carry user data. Go does not propagate it either.
- **Readiness of the transport and object store.** `/ready` checks only Postgres and the schema
  version. A worker that loses Redis or the object store stays ready and retries its steps.

## Not verified

- **GCS.** The GCS store is built and its settings are unit tested, but it has never run
  against a bucket or an emulator.
  Signed GCS URLs in `body.file` do not use the store and are covered below.
- **Media references beyond one cluster.** On 2026-12-21 the `audio` variant of
  [`deploy/e2e`](../deploy/README.md#audio-variant) passed on an OpenShift cluster with Whisper and
  llm-d-async v1.1.0: every scenario over `redis`, including a real signed GCS URL, and all but
  `media-gcs` over `sql`. An earlier manual run transcribed real signed GCS URLs over `sql`, path
  style and as `gcloud` writes them. Those runs used an arm64 gateway image and SeaweedFS.
  Translations, image edits, AWS S3 and media through the endpoint picker have not run against real
  servers.
- **The Go baseline of the difftest.** The difftest builds Go from this branch's tree, which
  predates Go v1.1.0 and lacks its media checks. No difftest scenario compares media lines; the
  checks were ported from Go's `main` at `8debbefc` and are covered by Rust tests only.
- **GCS under praxis.** The local praxis end-to-end test and `just praxis-serve` use the
  filesystem store. S3-backed uploads, downloads and batch completion with standalone workers
  passed on the qualification cluster through both Praxis and Envoy; GCS remains unverified. See the
  [qualification results](../deploy/qualification/results/cluster-2026-12-12.md).
- **Dashboards.** The Grafana dashboards are rendered by `helm unittest` and have not been
  loaded into a running Grafana.
- **The gateway variant of the GPU end to end.** Every scenario of `--variant gateway` passed
  on one CoreWeave cluster (Qwen2.5-32B-Instruct on two GPUs, 8 slots) with the redis and the sql
  transport; it has not run on any other cluster or model. Batch sizes follow the throughput
  measured at the start of each run, but the pass thresholds (round-robin share 0.5,
  global-strict share 0.25, priority p95 at most 3x the idle median) come from that one pool.
- **Benchmark numbers.** Local results come from containers in one podman VM on a laptop;
  only the Go to Rust ratio under identical conditions means anything
  ([bench README](../difftest/bench/README.md)).

## Behaviour differences from the Go gateway

Every HTTP-visible difference the difftest finds is listed with its reason in
[`allowlist.json`](../difftest/allowlist.json). The ones a client notices:

- **Ids.** `file-<32 hex>`, `batch_<32 hex>` and `batch_req_<32 hex>` instead of UUID-based ids.
- **Line-count validation at ingest.** An upload over `worker.ingest.max_lines` is stored and
  returned as a file; the batch that uses it fails with `too_many_lines` when a worker ingests
  it. Go rejects such an upload with 400. Not an option: Go counts lines on upload, the Rust
  worker counts them while it parses, so Go does the extra work here.
- **Endpoint picker header names.** The worker sends `x-llm-d-inference-objective` and
  `x-llm-d-inference-fairness-id`; Go sends the legacy `x-gateway-inference-*` names, which the
  endpoint picker still reads after the new ones.
- **Trace context.** The API stores its request span's context, parented on the client's
  `traceparent` when there is one; the Go API ignores an incoming `traceparent` and starts a new
  trace for every create. The worker sends the context in llm-d-async `metadata` (as Go does)
  and also in the request `headers`; `worker.dispatch.trace_context_headers: false` (set by
  `compat: go`) sends it in `metadata` only. Span names: `POST /v1/batches` for the API (Go:
  `api-create-batch`), then `process-batch` as in Go, with `dispatch` per chunk instead of Go's
  `ingest-and-plan` and `execute-job`.
- **Bodies byte for byte.** Request and response bodies of batch lines are not re-encoded; Go
  sorts their keys. The exception is a line with a signed GCS URL (Media references below).
- **Status codes.** A wrong method on a known path is 405 with `Allow` (Go: 404); cancelling a
  batch that cannot be cancelled is 409 (Go: 400); an `after` cursor naming no object is 404
  (Go: 400 when malformed); an unknown `purpose` filter returns an empty list (Go: 400).
- **Object fields.** `expires_at` is set at creation, `usage` is omitted when unknown rather
  than `null`, an uploaded file reports `processed`, `error.param` names the parameter, unknown ids are
  `invalid_request_error`, and `cancelling_at` is kept on a cancelled batch.
- **File deletion.** `DELETE /v1/files/{file_id}` marks the file; the gc role deletes its bytes
  on its next pass. Go deletes the object in the request. Not an option: deleting in the request
  could leave bytes without a row after a crash.
- **Tenant quota.** Each tenant may store `files.tenant_quota_bytes` (default 10 GiB) across all
  of its files; an upload past it gets 400 "File storage limit exceeded". Go has no quota.
  `files.enforce_tenant_quota: false` (set by `compat: go`) turns the quota and its per-tenant
  lock off.
- **Proxy token and tenant header.** As in Go, the tenant comes from `X-MaaS-Username` (last
  value wins) and the api role requires `X-Gateway-Token` to match the shared token in constant
  time; a missing or wrong token is 401 `authentication_error` "Missing or mismatched proxy
  token", as in Go. Differences: a missing tenant is 401 `invalid_request_error` "Missing tenant
  header" (Go: `authentication_error` "Missing tenant identity"); the token header cannot be configured as a pass-through header (startup refuses)
  where Go deletes it from the request; the token is read only from
  `BATCH_GATEWAY_PROXY_TOKEN` or `BATCH_GATEWAY_PROXY_TOKEN_FILE`.
- **OPTIONS.** Go's security header middleware answers any `OPTIONS` request with 204. The Rust
  gateway sends the same security headers on every response but routes `OPTIONS` like any other
  method, so a known path answers 405.
- **Invalid input.** Go stops at the first invalid line and fails the batch with no `errors`
  object. The Rust worker validates the whole file and fails the batch with up to
  `worker.ingest.max_recorded_errors` (100) entries in `errors`, each with code, message, line
  and param. It also skips blank lines (Go fails on them), enforces
  `worker.ingest.max_line_bytes`, rejects control characters in `custom_id`, and treats a line
  without `body.model` like any unrouted model (`model_not_found` in the error file, or
  `worker.routing.default_route`) where Go fails the batch. `body.stream: true` fails the batch
  in both, recorded in Rust as `stream_not_supported` with param `body.stream`.
  `worker.ingest.max_recorded_errors: 1` (set by `compat: go`) stops at the first invalid line
  as Go does, still recording it in `errors`.
- **Media references.** The checks are Go's, with these differences: a bad reference is recorded
  in the batch's `errors` as `invalid_media` with its line; a model without a `provider` fails
  only its signed URL lines (Go fails the batch); `mask`, `url`, `url[]`, `mask_image` and
  `reference_image` are refused on audio lines too; a signed URL may not name a port or hold
  characters that need escaping. A line whose signed URL is moved to `gcs_uri` is the one request
  whose body is not sent byte for byte: its top-level keys are sorted. Go's open changes
  [#831](https://github.com/llm-d/llm-d-batch-gateway/pull/831) and
  [#878](https://github.com/llm-d/llm-d-batch-gateway/pull/878) would remove some of these.
- **System prompt hash.** Lines are dispatched grouped by model, then by the FNV-32a hash of the
  first non-empty system message, with models in byte order of their names, as in Go. Lines
  sharing a model and hash keep input order; Go's unstable sort leaves their order unspecified.
  A system message whose content is neither a string nor an array of text parts
  fails the batch in Go; the Rust worker dispatches that line without a hash.
- **Error file codes.** llm-d-async `DEADLINE_EXCEEDED` is written as `batch_expired` (Go writes
  the llm-d-async code verbatim). A 2xx result whose body is not a JSON object is
  `invalid_response` (Go: `server_error` or `parse_error`), and so is a result with neither
  status nor error (Go treats it as 200). A submit the transport refuses is retried
  `worker.dispatch.max_submit_attempts` (5) times and then written as `dispatch_failed`; Go
  fails the line on the first refusal.
- **Output lines.** `response.request_id` is the upstream `x-request-id` when llm-d-async
  returns one (with `result_header_prefixes`), else the `batch_req_*` id; Go always writes the
  `batch_req_*` id. An empty non-2xx body becomes `{"error":{"message":""}}` (Go: `{}`).
- **Recovery cap.** As in Go, the fourth recovery of a batch fails it. Rust counts only claims
  after a lapsed lease (a release on shutdown is not a recovery), fails the batch with
  `errors` holding `processing_failed` "recovery attempts exhausted after 3", and writes the
  output and error files with `batch_failed` for the unfinished lines. Go logs the message,
  sets no `errors`, and writes files only for a batch it can resume.
- **Batches of a crashed owner.** Go's gc reconciler moves an orphaned batch past its deadline to
  `failed` and an orphaned `cancelling` batch to `cancelled`, both without files. In Rust the
  next owner finishes them as `expired` or `cancelled` with output and error files.
- **File lifetimes.** Uploads, output and error files expire after 90 days by default, as in Go.
  A configured `files.default_expires_after` or `worker.output.default_expires_after_seconds`
  of 0 or less means never; Go treats 0 or less as 90 days for uploads. An expired file stays
  readable, listable and usable as batch input until the gc role marks it for deletion, as in
  Go. A batch keeps its own copy of its input, so deleting or expiring the input file while the
  batch runs does not affect it.
- **File list order.** The default limit is 20 and the default order newest first, as in Go.
  Files are ordered by creation time; Go orders by id, which follows creation only by chance.
- **Storage keys.** Objects use Go's layout, `[<prefix>/]t-<61 hex digits of SHA-256 of the
  tenant>/<file id><ext>`, but the extension is dropped (`.jsonl` used) when the filename's
  extension contains a control character. The filename itself is kept as sent; Go keeps its
  base name. The worker's input copies and spilled bodies, under `worker.results.spill_prefix`,
  have no Go counterpart.
- **Upload form.** An unknown or repeated multipart field is 400 (Go ignores it). Purposes
  `assistants_output`, `batch_output` and `fine-tune-results` are refused on upload and `evals`
  is accepted. An upload over `files.max_file_bytes` is 413, with 64 KiB allowed for the form
  around the file (Go: 400, with 1 MiB).
- **Batch create.** `completion_window` takes whole `h`, `m` and `s` parts between
  `batches.min_completion_window` (1 s) and `batches.max_completion_window` (30 days); Go takes
  any Go duration, including `1.5h`, `0s` and negative values. `/v1/images/generations`,
  `/v1/images/edits` and `/v1/videos` are allowed endpoints by default. An integer `after`
  offset on a list is 404; Go accepts it.
- **Metadata limits** count characters; Go counts bytes.
- **Fairness header.** `worker.routing.fairness_id_from_tenant` defaults to on and replaces a
  client-sent `x-llm-d-inference-fairness-id`; Go's `send_fairness_header` defaults to off and
  keeps a client-sent value. This follows the flow-control work and may still change.
  `compat: go` turns it off; a client-sent value is still dropped.
- **Notifications.** A worker claims a new batch, and sees a cancellation, within milliseconds
  through Postgres `LISTEN`/`NOTIFY` (channels `batch_gateway_batch_created` and
  `batch_gateway_batch_cancelled`, sent by the API after its writes commit). Go polls only. Polling at
  `worker.claim_interval_ms` and `worker.lease_renew_interval_ms` remains the fallback, and
  `worker.batch_notifications: false` restores it alone
  ([architecture.md](architecture.md#notifications)); `batches.notifications: false` stops the
  API sending them, and `compat: go` sets both. With a worker running, a cancel sent right
  after create therefore usually finds the batch claimed and answers `cancelling`, and the
  batch ends `cancelled`, possibly after a few lines ran; Go usually answers `cancelled` at once. The
  difftest runs with notifications off for that reason.

### Operator differences

- **Defaults.** Batch lease 60 s (Go 5 min); concurrent batches per worker 4 (Go 5); gc interval
  60 s (Go 1 h); claim poll 1 s (Go 5 s). `compat: go` sets these four to Go's values
  ([operations.md](operations.md#go-compatibility)), with lease renewal every 120 s. Not
  covered by it: header read timeout 30 s (Go 10 s); shutdown timeout 30 s (Go 60 s); upload
  timeout 600 s (Go 900 s, so an upload taking between 10 and 15 minutes fails here); one
  observability port, 9090, for every role (Go 8081, 9090 and 9091). S3
  `virtual_hosted_style_request: false` means path style, the opposite sense of Go's
  `use_path_style: false`. Unknown keys and zero durations are refused at startup.
- **Knobs Go has and Rust does not.** pprof (`enable_pprof`), gc `dry_run`,
  `tls_cipher_suites` and ALPN (the system OpenSSL policy applies), `auto_create_bucket`,
  `gcs.project_id`, `verify_bucket_on_start`, `terminate_on_observability_failure`, an OTel
  sampling ratio and the standard `OTEL_*` variables, and Postgres and storage spans.
- **Chart.** No Gateway API HTTPRoute, TLS secret or cert-manager values. Opt-in NetworkPolicy
  support is described in [the deployment guide](../deploy/README.md#network-isolation). Probes
  switch to HTTPS when `config.observability.tls` is set.
- **No result checksums.** Go records a SHA-256 of each checkpointed result line; the Rust
  worker records none for result lines or spilled bodies.

## Operational limits

- **Duplicate inference after a crash.** Requests in flight when a worker dies are submitted
  again under new tokens by the next owner, so they can run twice. The first result recorded for
  a line wins and the output has each line once; the cost is the extra inference.
- **A lost Redis reply can hide a partial rejection.** The submit script sets the enqueue guard
  before it queues the request and Lua does not roll back. If the script fails after the guard
  and its reply is lost, the producer reports `Unknown`, the worker resubmits the same token,
  the guard answers "already enqueued", and the line waits for a result that never comes. The
  batch then ends `expired` at its deadline with that line as `batch_expired`. The `sql`
  transport is transactional and not affected.
- **Lost receive replies delay results.** When the reply of a receive is lost, the results it
  leased are delivered again only after `worker.transport.result_lease_ms` (5 minutes by
  default).
- **Results on `sql` are polled by default.** The producer checks the result table every
  `worker.transport.poll_interval_ms`. `worker.transport.result_notifications` adds a `LISTEN`
  on the channel an llm-d-async worker with `notify_results` notifies; it is off by default
  because an llm-d-async worker without that setting never notifies, and it has not run against
  one that does (only against Postgres with the same `pg_notify` call).
- **Single-tenant upload starts are grouped.** Quota reservations of one tenant run one
  transaction at a time, under a per-tenant advisory lock with a 1 s lock timeout. Within a
  process, the reservations that arrive while one is running share the next transaction, so a
  tenant's upload rate does not depend on that transaction's latency; across replicas, each
  replica's transaction waits for the others'. A group that cannot take the lock in three
  attempts answers 500 to every upload in it. Other tenants are not affected.
- **Store binding.** The files table is bound to the first bucket (with its key `prefix`) or
  directory it is used with. Moving to another store or prefix needs a new `files.table`.
- **Input copies.** The worker copies each batch's input file into the store under
  `worker.results.spill_prefix` before ingest and deletes it when the batch ends, so a running
  batch holds its input twice. The copy needs the worker's spill store to be the files store,
  which every supported configuration has.
- **Filesystem store.** Works only with one replica running every role.
- **Startup needs Postgres and the transport.** A process exits if Postgres or (for a worker)
  the transport is unreachable at startup, and relies on its supervisor to restart it. The S3
  and GCS stores are not contacted at startup: a wrong bucket, endpoint or credential shows up
  on the first upload, download or ingest. A filesystem root that cannot be created stops
  startup.
- **Trace context without a header copy.** Until llm-d-async installs its propagator when
  export is off ([upstream-proposals.md](upstream-proposals.md#install-the-trace-propagator-when-export-is-off)),
  the worker writes the context into the request `headers` as well as `metadata`. With
  llm-d-async export off, the model server therefore sees the worker's `dispatch` span as its
  parent, which llm-d-async did not record.
- **FIPS.** Crypto, RNG and TLS go through the system OpenSSL, and `cargo deny` bans `ring` and
  `aws-lc-rs`. Pure-Rust hashing still enters through dependencies: `sha2`, `hmac`, `hkdf` and
  `md-5` through `sqlx-postgres` for SCRAM and MD5 password authentication, and `md-5` through
  `object_store`. A strict FIPS boundary needs Postgres authentication that does not use them
  (for example client certificates) and a review of the `object_store` use.

### Embedded in praxis

Details and the configuration that limits each one are in the
[filter README](../crates/praxis-batch-filters/README.md#differences-from-the-standalone-server).

- **Uploads are buffered in memory.** praxis delivers a buffered body only, so each upload is
  held whole (up to `max_buffer_bytes`) before it is parsed. Size the praxis pods for
  concurrent uploads.
- **Downloads lose `Content-Length` and are capped.** praxis strips it from streamed responses
  and sends them chunked; a file larger than `body_limits.max_response_bytes` is cut off after
  the 200 status was sent, so the client sees a truncated body.
- **`http_request_duration_seconds` is a summary.** The praxis Prometheus recorder sets buckets
  only for its own body-size histograms, so the family has quantiles, `_sum` and `_count`, and
  no `_bucket` series.
- **praxis's 413 is not an OpenAI envelope.** A body over the praxis limits gets
  `{"error":"request body too large"}` from praxis, without `x-request-id`, and is not counted in
  the gateway's metrics.
- **A filter without a `path_prefix` condition buffers every request.** praxis buffers the
  body of every request on the chain for a filter that asks for bodies, unless a condition keeps
  the request away from it. Give each filter its `path_prefix` (`/v1/files`, `/v1/batches`), or
  every request on the chain, whatever its route, is held in memory up to `max_buffer_bytes`
  before the filters run.
- **The stored trace parent is a span praxis may not export.** With a praxis `trace_context`
  filter before them, the filters store the hop context it queued: same trace id, and as parent
  the span id praxis generated for the hop. The filters are terminal, so praxis never sends that
  hop upstream, and whether the span is exported depends on praxis's own tracing. The worker's
  `process-batch` span then has a parent missing from the trace. Without that filter the
  client's own context is stored.
- **Praxis ownership.** Header mode reads the trusted tenant header; do not place
  `state_owner` before it because it strips those headers. Optional `policy_identity` reads
  the authenticated policy identity directly and supports a separate durable batch budget;
  see the [Praxis quota guide](../deploy/guides/praxis-quota/README.md).
