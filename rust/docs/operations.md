# Operations

How to run the Rust batch gateway. [architecture.md](architecture.md) explains the moving
parts; [`config.example.yaml`](../crates/batch-gateway/config.example.yaml) lists every key
with its default; [`deploy/README.md`](../deploy/README.md) covers the Helm chart.

```sh
batch-gateway --config /etc/batch-gateway/config.yaml          # or BATCH_GATEWAY_CONFIG
batch-gateway --config /etc/batch-gateway/config.yaml --check  # validate, read keys and certs, connect to nothing
```

Unknown keys are rejected. Durations are whole seconds, except in the `worker` section, where
they are milliseconds (`*_ms`).

## Configuration

What each section needs decided. Everything not named here has a usable default.

| Section | Decide |
|---|---|
| `roles` | Which of `api`, `worker`, `gc` this process runs. `worker` requires a `worker` section. |
| `compat` | `native` (default) or `go`; see [Go compatibility](#go-compatibility). |
| `api` | `listen`; `request_timeout` (408 past it, uploads excepted); `max_json_body_bytes`; `shutdown_delay` and `shutdown_timeout` against the orchestrator's grace period; `connections` and `tls` (below). |
| `observability` | `listen` (must differ from `api.listen`); `readiness_timeout`. |
| `tenancy` | `header` (default `X-MaaS-Username`) set by the trusted proxy in front of the gateway, and `proxy_token_header` (default `X-Gateway-Token`) carrying the proxy's shared token, read from `BATCH_GATEWAY_PROXY_TOKEN` or `BATCH_GATEWAY_PROXY_TOKEN_FILE` and required by the api role. Leave `default_tenant` unset unless every request without the header may share one tenant; setting it turns the token check off. |
| `postgres` | `url`, `ssl_mode` (default `verify-full`), `ssl_root_cert`, `max_connections`. |
| `store` | Exactly one of `filesystem`, `s3`, `gcs`, and its bucket or root; `s3` and `gcs` take a key `prefix`. |
| `files` | `max_file_bytes`, `tenant_quota_bytes`, `upload_timeout`, `default_expires_after` (default 90 days; 0 or less never expires). The abandon and cleanup settings rarely need changing. |
| `batches` | `extra_endpoints`, the completion window range, `pass_through_headers`. |
| `gc` | `interval`, `orphaned_output_grace` (see [Garbage collection](#garbage-collection)). |
| `worker` | `routing` (a queue for every model served), `transport` (kind, URL, `result_queue`), `max_concurrent_batches`, `ingest.max_lines`, `results.spill_threshold_bytes`, `output.default_expires_after_seconds` (default 90 days; 0 or less never expires). `batch_notifications` (default on) and, on `sql`, `transport.result_notifications` (default off) add Postgres `LISTEN` sessions that cut claim, cancel and result latency below the poll intervals. |
| `logging`, `tracing` | `format` (`json` or `text`), `level` (`RUST_LOG` replaces it); `otlp_endpoint`, `service_name`, `sampler` (see [Tracing](#tracing)). |
| `sealing` | Scheme and keys (see [Sealing keys](#sealing-keys)). |

## Go compatibility

The options below make the gateway do per request or per batch work the Go gateway does not, or
have defaults that differ from Go's. Each has no fixed default: unset, it takes its `native`
value, or its `go` value under `compat: go`, which is what the Go gateway does. A value set in
the file wins under either mode, so `compat: go` plus one option set back to its `native` value
measures that option's cost alone. Startup and `--check` log the mode and the resolved value of
each option of the roles the process runs (`compat options`, and `worker compat options` with
the worker role). The chart sets `compat` from its top-level `compat` value.

| Option | `native` | `go` | Off or at its `go` value |
|---|---|---|---|
| `files.enforce_tenant_quota` | `true` | `false` | An upload takes no per-tenant advisory lock and reserves nothing. Usage is still appended to the [quota ledger](#storage-quota-ledger) at commit and purge, so turning enforcement back on starts from the right usage, but only reservations fold the ledger: it gains a row per upload and per purge until then. Lost: a tenant can store past `files.tenant_quota_bytes`. `files.max_file_bytes` still holds. |
| `batches.notifications` | `true` | `false` | Batch create and cancel send no `pg_notify` after their commit, one statement less each. Lost: a worker finds a new batch only at `worker.claim_interval_ms` and a cancellation only at `worker.lease_renew_interval_ms`. Set it with `worker.batch_notifications`: either one off leaves the other's work unused. |
| `worker.batch_notifications` | `true` | `false` | No `LISTEN` session per worker process. Lost: the same latency as above. |
| `worker.max_concurrent_batches` | `4` | `5` | Go's `num_workers`. |
| `worker.claim_interval_ms` | `1000` | `5000` | Go's `poll_interval`. Fewer claim queries; a new batch waits longer to be claimed. |
| `worker.lease_ttl_ms` | `60000` | `300000` | Go's 5 minute lease. A crashed worker's batches are taken over later. |
| `worker.lease_renew_interval_ms` | `15000` | `120000` | Fewer renewals. Go renews at half the lease; this must be less than half. |
| `worker.dispatch.trace_context_headers` | `true` | `false` | The trace context goes in llm-d-async `metadata` only, as in Go, not also copied into each request's `headers`. Lost: a consumer that reads only headers (llm-d-async without `OTEL_EXPORTER_OTLP_ENDPOINT` forwards headers but not metadata) gets no trace context. |
| `worker.routing.fairness_id_from_tenant` | `true` | `false` | No `x-llm-d-inference-fairness-id`. Lost: the endpoint picker's flow control puts every tenant in one fairness queue. A client-sent value is still dropped (Go keeps it). |
| `worker.ingest.max_recorded_errors` | `100` | `1` | Ingest stops at the first invalid line instead of validating the whole file. Lost: `errors` names only that line. The batch still fails with it recorded (Go records nothing). |
| `gc.interval` | `60` | `3600` | Fewer gc passes. Expired and deleted files, abandoned uploads and stranded ledgers are cleaned up later, and deleted bytes stay in the store and count against the quota longer. |

`compat: go` does not make stored state readable by Go. A direct Rust-to-Go binary
rollback is unsupported; use the [drained Go/Rust transfer](runbooks/go-rollback.md)
for bidirectional state migration and quota handling.

`compat: go` does not change:

- **Wire format.** Ids, status codes, object fields, header names, span names and the other
  client-visible differences in [known-gaps.md](known-gaps.md#behaviour-differences-from-the-go-gateway).
- **Sealing.** Pass-through headers are sealed unless `sealing.enabled: false`; Go stores them in
  plaintext. Turning sealing off is a security decision left to that key.
- **Timeouts.** `api.connections.header_read_timeout`, `api.shutdown_timeout`,
  `files.upload_timeout`, `worker.results.receive_wait_ms` and `worker.poll_interval_ms` bound
  waiting rather than add work; their Go counterparts are not the same knobs.
- **Work Rust needs for its guarantees.** Deleting a file marks it and the gc role deletes the
  bytes, so a crash cannot leave bytes without a row. Every line is recorded in the ledger with
  its request id before it is submitted, and each result in the ledger, so a takeover never
  submits or writes a line twice. An upload is a pending row before it is a file, so an
  abandoned upload is found and reclaimed. A batch copies its input file, as Go copies it to
  local disk. None of these has an option.
- **`worker.dispatch.max_submit_attempts`.** Go fails a line on the first refused submit;
  setting this to 1 would also fail lines resubmitted after a takeover.

## Secrets

Each variable replaces one setting; `VARIABLE_FILE` names a file holding the value instead (one
trailing newline removed). Setting both forms is an error, and a store or transport secret needs
the matching kind in the file.

| Variable | Setting |
|---|---|
| `BATCH_GATEWAY_POSTGRES_URL` | `postgres.url` |
| `BATCH_GATEWAY_S3_SECRET_ACCESS_KEY` | `store.s3.secret_access_key` |
| `BATCH_GATEWAY_S3_SESSION_TOKEN` | `store.s3.session_token` |
| `BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY` | `store.gcs.service_account_key` |
| `BATCH_GATEWAY_WORKER_REDIS_URL` | `worker.transport.url` (kind `redis`) |
| `BATCH_GATEWAY_WORKER_SQL_URL` | `worker.transport.url` (kind `sql`) |

S3 and GCS also read the provider's standard variables (`AWS_*`, `GOOGLE_*`); S3 falls back to
the AWS credential chain when `access_key_id` is unset. Connection errors never print the
Postgres URL or its credentials.

## Sealing keys

Pass-through headers are sealed at rest by default. With `sealing.enabled: true` and no key, the
process refuses to start. Key formats, the envelope and the security properties of each scheme
are in the rustdoc of [`batch_gateway_core::sealing`](../crates/batch-gateway-core/src/sealing.rs).

- **`symmetric`** (default): a keyring of 256-bit keys, each read from `file` or `env`, never
  from the configuration file. Generate one with `openssl rand -hex 32 > k1.key && chmod 600
  k1.key`. Every key opens; `active_key` seals. This scheme authenticates origin.
- **`kem`**: sealing needs only `public_key_file`, opening needs the private key. The only usable
  algorithm is `ecdh-p384`; `ml-kem-768` and `ml-kem-1024` keys are read and validated, then
  refused at startup. `kem` does not authenticate origin, so anyone who can write the batches
  table and knows the public key can plant headers that open (the worker still applies the
  allowlist).

Which process needs what: the `api` role seals, the `worker` role opens, `gc` needs no key.

Rotate in this order:

1. Add the new key to every opener (worker processes) and roll them out.
2. Make it `active_key` on the API processes and roll them out.
3. Remove the old key only when no stored envelope names it. Headers are cleared at terminal
   status, so wait for every batch created before step 2 to finish (at most
   `batches.max_completion_window` plus finalization).

What failure looks like: an envelope naming a key the worker does not hold, or one that fails
authentication, is not retried. A `validating` batch fails with error code
`pass_through_headers_unavailable`; in a batch already running (after a takeover), every line
not yet submitted ends with that code in the error file. Activating a key on the API before the
workers hold it fails every batch created in between. A transient OpenSSL failure is retried. Turning sealing on after running with it off
fails batches whose headers were stored in plaintext unless `accept_plaintext: true` is set
until they are gone; the process logs a warning while it is set.

## Listeners and TLS

Both listeners take the same `connections` and `tls` keys.

- `connections.max_connections` (1024): connections served at once; more wait in the kernel
  accept backlog.
- `connections.header_read_timeout` (30 s): time to send a complete request head, also the
  HTTP/1.1 idle timeout.
- `connections.http2_keep_alive_interval` and `_timeout` (20 s each): HTTP/2 pings. With the
  interval at 0, an idle HTTP/2 connection stays open until the client closes it; a client that
  answers pings keeps it open either way.
- `tls`: `cert_file`, `key_file`, `min_version` (`"1.2"` or `"1.3"`), `client_ca_file` for
  mutual TLS, `handshake_timeout`. TLS is OpenSSL; ALPN offers `h2` and `http/1.1`. Files are
  read at startup: restart to use a renewed certificate.

Request limits: JSON bodies over `api.max_json_body_bytes` get 413; an upload whose
`Content-Length` exceeds `files.max_file_bytes + files.max_form_overhead_bytes` gets 413 before
it is read, and a file part that crosses `files.max_file_bytes` gets 400 (`param: file`) as soon
as it does. Uploads are bounded by `files.upload_timeout`, other requests by
`api.request_timeout`.

## Readiness and shutdown

The observability listener serves `GET /health` (liveness), `GET /ready` and `GET /metrics`. The
API listener also answers `GET /health`. `/ready` returns 200 when Postgres answers within
`observability.readiness_timeout` and the schema is at a migration this binary serves (one
query, see [Schema migrations](#schema-migrations)); it does not check Redis, the llm-d-async
schema or the object store.

Startup connects to Postgres, checks the schema version, and opens the byte store; a worker also
opens its transport. It runs no DDL. Any failure exits the process, so it restarts until its
dependencies are up and the schema is migrated.

On SIGTERM or SIGINT:

1. `/ready` returns 503 at once; both listeners keep accepting for `api.shutdown_delay`.
2. The roles stop. Listeners stop accepting and drain in-flight requests, the worker releases
   every batch it owns so another replica claims it at once, and a gc pass in progress is
   abandoned. All of this, and uploads whose client went away, get `api.shutdown_timeout`.
3. The observability listener stops and the process exits, non-zero if anything did not drain.

Set the orchestrator's grace period above `shutdown_delay + shutdown_timeout`.

## Scaling

- **api** is stateless. Scale freely behind a load balancer.
- **worker** replicas share batches through Postgres leases. Each works on up to
  `worker.max_concurrent_batches` batches and runs `worker.results.collectors` receive loops on
  the shared result route. Inference concurrency is set by llm-d-async (`--concurrency`), not by
  the gateway.
- **gc** needs one replica. Cleanup of a file row is leased (`files.cleanup_lease`), so a second
  replica does no harm.
- The filesystem store works only with every role in one process on one replica and a
  persistent volume.

Leases: `worker.lease_ttl_ms` (60 s) is how long a dead worker holds its batches;
`lease_renew_interval_ms` must be under half of it. A lower TTL means faster takeover, and the
shorter renew interval it needs means more Postgres writes.

## What to monitor

Every family is defined in [metrics.md](metrics.md). Signals that mean something is wrong:

| Metric | Bad value | Likely cause |
|---|---|---|
| `jobs_processed_total{result="failed"}` | rising | Permanent step failures; look for `batch step failed for good` in logs |
| `jobs_processed_total{result="lost_ownership"}` | non-zero | Lease renewals failing: Postgres slow or the worker stalled past `lease_ttl_ms` |
| `job_queue_wait_duration_seconds` | growing with `active_workers` equal to `total_workers` | Workers saturated; add replicas or raise `max_concurrent_batches` |
| `batch_job_e2e_latency_seconds_count{status="expired"}` | rising | Batches not finishing in their window: llm-d-async or the model servers too slow |
| `batch_gateway_worker_submits_unknown_total` | rising | Transport unreachable or timing out |
| `batch_gateway_worker_submits_rejected_total` | non-zero | The transport refuses requests; lines fail with `dispatch_failed` once attempts are used up |
| `batch_gateway_worker_lines_failed_unrouted_total` | non-zero | Clients name a model missing from `worker.routing` |
| `batch_gateway_worker_results_unparsable_total` | non-zero | llm-d-async writing results the producer cannot read (version skew) |
| `batch_gateway_worker_results_without_token_total` | non-zero | A Redis llm-d-async processor older than v0.10.0 is writing results; its lines stay open until the batch expires |
| `batch_gateway_worker_results_discarded_total` | steady rate | Duplicate deliveries or results of replaced tokens, usually after takeovers |
| `batch_gateway_worker_pass_through_headers_dropped_total` | non-zero | Stored headers no longer on `batches.pass_through_headers` |
| `batch_gateway_worker_listener_connected` | 0 for more than a few seconds | The worker cannot hold its `LISTEN` session; it polls, so claims, cancellations and (with `result_notifications`) results wait for their poll intervals |
| `request_errors_by_model_total` | rising for one model | That model's server failing |
| `batch_gateway_gc_runs_total{result="error"}` | non-zero | A sweep failing; it retries next pass |
| `batch_gateway_gc_items_total{outcome="deferred"}` | rising | File byte deletion failing in the object store |
| `file_storage_operations_total{status="exhausted"}` | non-zero | Object store transient failures left after the client's retries |
| `http_requests_total{status="503"}` | non-zero | Postgres pool exhausted or unreachable |

The gateway does not export llm-d-async queue depth or `process_*` metrics; use llm-d-async's
own metrics and container metrics.

## Tracing

With `tracing.otlp_endpoint` set (plaintext OTLP gRPC), the process exports spans under
`tracing.service_name`; the chart names them `batch-gateway-api`, `batch-gateway-worker` and
`batch-gateway-gc`. `tracing.sampler.kind` is `always_on` (default), `parent_based_ratio` (follow
a sampled parent, otherwise keep `ratio` of new traces) or `ratio` (keep `ratio` of traces,
ignoring the parent). How the context travels is in
[architecture.md](architecture.md#trace-context).

- The context is stored on every batch whether or not spans are exported, so a gateway without
  an endpoint still passes the client's trace id to llm-d-async and the model servers.
- Spans are created at `info`. A `level` or `RUST_LOG` that turns `info` off for the gateway
  crates turns the API and worker spans off too; propagation then falls back to the stored
  client context.
- Each hop samples on its own. The endpoint picker defaults to `parentbased_traceidratio` at 0.1
  and vLLM and llm-d-async to the OTel SDK defaults (`parentbased_always_on`); a parent-based hop
  keeps a trace only when the gateway marked it sampled. `always_on` and `ratio` ignore the
  client's sampled flag; with export on, the hops after the gateway follow the gateway's
  decision, and with it off, the client's.
- Per hop, to see the whole trace: llm-d-async needs `OTEL_EXPORTER_OTLP_ENDPOINT` (without it,
  it neither exports nor extracts, and forwards our header unchanged); the endpoint picker needs
  `--tracing=true` (chart `router.tracing.enabled`); vLLM needs `--otlp-traces-endpoint` and
  records one `llm_request` span per request (the stock `vllm/vllm-openai:v0.31.0` image has the
  OpenTelemetry packages). Working settings: [`deploy/e2e`](../deploy/e2e) (gateway variant).
- Spans per line, as the gateway e2e records them in Jaeger: `dispatch` (worker), then
  llm-d-async `process-request` and its `http-request`, then the endpoint picker's `request`
  (children `request_orchestration`, `tokenize`, `run_scheduler_profile`, `filter_endpoints`,
  `scoring`, `scorer.<plugin>`, `pick_endpoints`), with vLLM's `llm_request` a child of `request`.
  An Istio gateway without a mesh tracing provider passes `traceparent` through unchanged and
  adds no span.
- Batches created before the upgrade to batches schema 2 have no stored context; their worker
  spans start new traces.

## Flow control through the endpoint picker

The worker leaves admission and fairness to the llm-d-router endpoint picker in front of the
model servers. Per route (`worker.routing.models.*` or `default_route`), `inference_objective`
names an InferenceObjective; the worker sends it as `x-llm-d-inference-objective` and, with
`fairness_id_from_tenant` (default), the batch tenant as `x-llm-d-inference-fairness-id`. These
are set after the pass-through headers, and the allowlist refuses both names, so a client cannot
change its band or flow.

The worker also puts the authenticated tenant in llm-d-async request metadata under
`worker.dispatch.tenant_metadata_key` (default `userid`, including under `compat: go`). This
lets `redis-quota` and `sql-quota` gates identify tenants. Set the key to match the gate's
`attribute`; set it to `null` to disable this stamp. Disabling it lets traffic bypass quota
gates that pass requests without that attribute. The value comes from the batch owner, not
client-supplied batch metadata. It is not copied into HTTP headers. Trace metadata is retained,
and `traceparent`, `tracestate` and `baggage` are reserved keys.

What the endpoint picker needs for batch traffic:

- The `flowControl` feature gate, a priority band for the batch objective (for example -10)
  with `round-robin-fairness-policy` so tenants share it, and a queue TTL under llm-d-async's
  `--request-timeout` (default 5m). The default fairness policy is `global-strict`, which serves
  flows in arrival order and lets one tenant's large batch hold everyone else back.
- llm-d-async `--concurrency` well above the pool's dispatch capacity. llm-d-async drains its
  queue earliest deadline first, so tenants interleave only among requests waiting in the
  endpoint picker at the same time. The endpoint picker's queue holds at most `--concurrency`
  minus the running requests (248 in the e2e: 256 less 8 slots); the rest wait in llm-d-async,
  where a later batch of another tenant waits behind them regardless of fairness. In the e2e,
  with a 32-line batch sent behind a large one under round-robin, the share of the large batch
  served after the small one fell from 0.79 (224 lines, all in the endpoint picker) to 0.67
  (315 lines).
- InferencePool `failureMode: FailClose` if fairness must hold: under `FailOpen` an unreachable
  endpoint picker lets requests through unqueued.

What shedding looks like: a request rejected for capacity or a per-flow limit gets 429
`rejected-saturated` or `rejected-flow-limit`, one whose queue TTL ran out 429
`rejected-ttl-expired`, and one with no endpoints 503 `rejected-no-endpoints` (header
`x-llm-d-request-dropped-reason`). llm-d-async retries 429 and 5xx with backoff until the
request's deadline, which is the batch's `expires_at`, so shedding delays lines rather than
failing them. A line still refused when the batch expires ends in the error or output file with
`batch_expired` or the last 429 or 503 response. Watch
`llm_d_epp_flow_control_requests_total{outcome=~"Rejected.*|Evicted.*"}` (outcomes seen in the
e2e: `Dispatched`, `EvictedTTL` for a queue TTL, `EvictedContextCancelled` for a caller that
closed the request while it was queued), `llm_d_epp_flow_control_queue_size` and
`llm_d_epp_flow_control_request_queue_duration_seconds` per `fairness_id` and `priority`,
`llm_d_epp_flow_control_pool_saturation`, and llm-d-async's
`llm_d_async_async_request_retries_total` and `llm_d_async_async_shedded_requests_total`; a
steady rejection rate means every retry costs an llm-d-async round trip and an admission. With
the tenant as fairness ID, `fairness_id` takes one label value per tenant up to the endpoint
picker's label cap; `llm_d_epp_fairness_id_overflow_total` counts requests folded into the
overflow value past it. The worker does not send
`x-llm-d-slo-ttft-ms` ([known-gaps.md](known-gaps.md)).

## Garbage collection

The `gc` role runs every `gc.interval` seconds:

- `files`: marks expired files for deletion, fails uploads pending longer than
  `files.abandon_after`, then leases cleanup rows (`files.cleanup_lease`), deletes their bytes
  and purges them, `files.reap_batch_size` rows per step. A deleted file's bytes go here, not in
  the `DELETE` request. Quota is released at purge.
- `stranded_ledgers` (needs a `worker` section): deletes ledger rows and spilled bodies of
  terminal batches whose owner did not, `gc.worker_sweep_limit` batches per pass.
- `orphaned_outputs` (needs a `worker` section): for finalization attempts older than
  `gc.orphaned_output_grace`, deletes output and error files the batch does not reference.

Grace constraints, checked at startup: `gc.orphaned_output_grace` greater than
`files.system_write_timeout`; `files.abandon_after` at least `upload_timeout +
reconciliation_timeout + abandon_margin` and at least `system_write_timeout + abandon_margin`.

## llm-d-async

The producer is wire-compatible with llm-d-async v1.1.0 and is tested against the
`ghcr.io/llm-d/llm-d-async:v1.1.0` image. On `redis`, every processor writing to the result route
must be v0.10.0 or newer. Older ones omit the request token, and the gateway drops their results
because it reuses request IDs under new tokens after a takeover. Run the processor with:

- `--transport=redis-sortedset` or `--transport=sql`, matching `worker.transport.kind`, and a
  `--transport-config-file` whose queues include every queue named in `worker.routing`
  (`models.*.queue`, `default_route.queue`), each with `igw_base_url` pointing at the inference
  gateway or model server. The gateway sets each request's path from the batch endpoint.
- No `result_queue_name` on any queue entry: it overrides the result route the gateway stamps on
  each request, and results then go where the gateway does not read. The top-level
  `result_queue_name` is only a fallback and may equal `worker.transport.result_queue`.
- `--request-timeout` (default 5m) bounds one inference request; raise it for long generations.
- `--concurrency` (default 64 per pool) is the dispatch concurrency.
- Kubernetes client configuration (in-cluster service account or a kubeconfig) even with
  `--metrics-endpoint-auth=false`: the processor exits at startup without one. No RBAC is needed
  with auth off.

Working manifests: [`deploy/e2e/manifests`](../deploy/e2e/manifests).

Transport requirements:

- **redis**: standalone Redis or Valkey; Sentinel and Cluster are not supported. Use
  `maxmemory-policy noeviction`, since evicting queue, guard or result keys loses requests or
  results. `rediss://` for TLS.
- **sql**: the processor owns the schema and migrates it at startup, so start and upgrade
  llm-d-async before the gateway worker; the producer refuses a schema older than version 2. It
  may share the gateway's Postgres server; use a separate database.

### Media references

Lines for `/v1/audio/transcriptions`, `/v1/audio/translations` and `/v1/images/edits` carry
references that llm-d-async turns into multipart uploads. The audio endpoints must be listed in
`batches.extra_endpoints`. The worker accepts these forms and fails the batch with
`invalid_media` for anything else:

| Field | Forms |
|---|---|
| audio `body.file` | `s3://bucket/key`, a base64 `data:` URL, or a signed GCS V4 `https` URL |
| image edit `body.images[].image_url` | `s3://bucket/key` or a base64 `data:image/...` URL |

- **`s3://` references** are read with llm-d-async's credentials. When the files store is S3, a
  reference into its bucket must stay in the batch tenant's folder. Access to any other bucket is
  up to the transform's `allowedBuckets`.
- **Signed GCS URLs** need `provider` on the model's route, equal to the `provider` of the
  llm-d-async `gcs_file_multipart` transform. The worker sends the URL as `gcs_uri` and the
  provider in request metadata. The URL's host must be in `worker.dispatch.gcs_signed_url_hosts`
  and in the transform's allowed hosts.
- `gcloud storage sign-url` puts the bucket in the host, so its URLs need
  `<bucket>.storage.googleapis.com` in both host lists. When it signs by impersonating a service
  account, a URL lives at most 12 hours.
- A signed URL must outlive the batch deadline, `created_at` + `completion_window`. V4 URLs live
  at most seven days, so a longer window cannot use them. A URL that expires sooner, or a route
  without a provider, fails that line with `invalid_request_error`; the rest of the batch runs.

A signed URL grants access to its object. The worker never puts one in an error message, but it
is stored in the input file and, until the request finishes, in the llm-d-async queue.

## Postgres

- Version 13 or newer; `batch-gateway migrate` refuses older servers.
- Connections per process: `postgres.max_connections` (default 10), one pool shared by every
  role in the process. A worker on the `sql` transport adds one pool per distinct request queue
  in `worker.routing`, each up to `worker.transport.max_connections` (default 8). A worker
  process holds one more connection to the gateway database for `worker.batch_notifications`
  (`application_name` `batch-gateway-batch-listener`) and, with
  `worker.transport.result_notifications`, one more to the transport database. Budget the
  server's `max_connections` for every replica plus the llm-d-async processor.
- Batch create and cancel run `pg_notify` in a statement of their own after their write
  commits, whether or not a worker listens, unless `batches.notifications` is off. Postgres
  serializes the commits of transactions that notify on a database-wide lock; this statement
  changes no rows, so its commit does not wait for a WAL flush while it holds that lock. A
  connection pooler in transaction mode must not sit between the worker and Postgres, since
  `LISTEN` needs a session.
- Timeouts: API transactions set `statement_timeout` 30 s and `lock_timeout` 1 s, worker
  transactions 60 s and 5 s, transactional migrations a 30 s lock timeout. Every pooled
  connection starts with the API values as session defaults, which bound the API statements
  that run outside a transaction (file reads, upload completion, batch create and its
  notification); `migrate` clears them on its connection. Behind a pooler in transaction mode
  the session defaults may not reach the server connection that runs a statement. Retryable failures (serialization, lock timeouts, cancelled statements,
  failover) get up to three attempts on the API path; the worker retries with backoff
  within `step_retry_budget_ms`.
- Pooled connections: one used within the last second goes to its caller without a check,
  as in pgxpool; one idle longer is pinged first and replaced if dead. Every connection is
  pinged as it returns to the pool, which also completes the rollback of an abandoned
  transaction.
- After a Postgres restart or failover, or a restart of a pooler in front of it, a statement
  that lands on a connection used in the last second fails with a retryable error and that
  connection is closed. The failure marks every connection idle since then for a check before
  its next use, so a process sees about one such failure per pool, not one per connection.
  What it costs depends on the caller: an API request retries on another connection; a worker
  step, a lease renewal or a claim runs again at its next interval; a lease release on
  shutdown retries; a gc sweep or a readiness probe fails once and runs again on its next
  pass; result checkpoints are left unacknowledged and redelivered. Startup and `migrate` run
  on a connection they have just opened and exit on a failure, for their supervisor to
  restart.
- `ssl_mode` defaults to `verify-full`: give `ssl_root_cert` for a private CA, or lower the mode.

### Storage quota ledger

A tenant's usage is `sum(bytes)` over its rows of the files table (`files.table`, default
`batch_gateway_files`) in every state, and is kept in the ledger table `<files.table>_usage`:
every gateway statement that changes a row's bytes appends the change there, and a reservation
reads the ledger, not the rows. A write to the files table from outside the gateway (a manual
`UPDATE` or `DELETE`, a restore of the files table alone, a process of an older release still
running) does not touch the ledger, and the tenant's quota is off by the difference until the
ledger is rebuilt.

An upload reserves the smaller of its size bound and the tenant's remaining quota with a pending
row before it writes bytes, under the tenant's quota lock (below); completion replaces the
reservation with the actual size, and a failed or abandoned upload keeps it until the gc role
purges the row. A process runs one reservation transaction per tenant at a time and puts every
reservation of that tenant that arrives meanwhile into the next one, granting each, in arrival
order, what it would get alone; the tenant's total never passes `files.tenant_quota_bytes`
through uploads.

Rebuild one tenant's ledger, with the gateway running, under the tenant's quota lock:

```sql
BEGIN;
SELECT pg_advisory_xact_lock(hashtext('batch-gateway-files-quota'),
       hashtext(('batch_gateway_files'::regclass::oid)::text || ':' || 'TENANT'));
WITH cleared AS (DELETE FROM batch_gateway_files_usage WHERE tenant_id = 'TENANT')
INSERT INTO batch_gateway_files_usage (tenant_id, bytes)
SELECT 'TENANT', sum(bytes)::bigint FROM batch_gateway_files
WHERE tenant_id = 'TENANT' HAVING sum(bytes) <> 0;
COMMIT;
```

To rebuild every tenant, stop every process using the files table (`api` and `gc` roles, praxis
filters, `worker` roles), then run `DELETE FROM batch_gateway_files_usage` and
`INSERT INTO batch_gateway_files_usage (tenant_id, bytes) SELECT tenant_id, sum(bytes)::bigint
FROM batch_gateway_files GROUP BY tenant_id HAVING sum(bytes) <> 0` in one transaction.

## Object store

- One bucket (or directory) holds input files, output and error files, and, under
  `worker.results.spill_prefix`, a copy of each running batch's input file and spilled bodies.
  Every role and the praxis filters must use the same one. Size the bucket for one extra copy of
  every running batch's input; it is deleted when the batch ends.
- File objects are stored under Go's layout, `[<prefix>/]t-<61 hex digits>/<file id><ext>`.
  `store.s3.prefix` and `store.gcs.prefix` put every object of the gateway under one key prefix.
- The files table is bound to the first store it is used with (`s3://bucket[/prefix]`,
  `gs://bucket[/prefix]` or `file://<root>`); a process configured with another store or prefix
  refuses to start. To move stores, use a new `files.table`.
- Buckets must be unversioned, or deleted files keep their bytes. Add a lifecycle rule that
  aborts incomplete multipart uploads; a crash mid-write leaves parts behind.
- Local staging files (`<object>#<digits>`) are swept at startup and on every GC file pass,
  even when no catalog row remains. A file must be older than the larger of the client and
  system write abandonment thresholds; recent writes, committed objects and symlinks are
  left alone. Run the `gc` role against the same filesystem volume. Removed remnants count
  under `batch_gateway_gc_items_total{sweep="files",outcome="staging_removed"}`.
- Client timeouts and retries are under `store.s3.client` and `store.gcs.client`.

## Schema migrations

`batch-gateway migrate` applies the numbered migrations of the `files.table` and
`batches.table` pair, checks every table against its contract (columns, primary keys, unique
indexes), and exits. It reads only `postgres` and the two table names from the configuration.
Serving processes (every role and the praxis filters) never run DDL.

```sh
batch-gateway --config config.yaml migrate            # apply pending migrations
batch-gateway --config config.yaml migrate --dry-run  # print what would be applied
batch-gateway --config config.yaml migrate --status   # applied and pending migrations
batch-gateway --config config.yaml migrate --verify   # history and table contracts, no changes
```

Exit codes: 0 when the schema is current (after applying, for `migrate`), 1 on an error, 2 on a
usage error, 3 when `--dry-run`, `--status` or `--verify` find migrations pending. Reports go to
standard output, logs to standard error.

The chart runs `migrate` as an initContainer of every Deployment (`migrations.enabled`, default
`true`; see [deploy/README.md](../deploy/README.md)). Concurrent runs are safe: a run polls
`pg_try_advisory_lock(hashtext('batch-gateway-migrate'), hashtext(current_schema()))` every
250 ms, so each migration is applied once, and a waiting run holds no snapshot that a
concurrent index build would wait for. Transactional migrations run with `lock_timeout` 30 s.

| Number | Name | Kind | Applied as | What |
| --- | --- | --- | --- | --- |
| 0001 | `baseline` | breaking | one transaction | every table and index but the dispatch order index |
| 0002 | `ledger_dispatch_order_index` | compatible | autocommit | `CREATE INDEX CONCURRENTLY <batches.table>_req_ord_idx` |

### History

`batch_gateway_migrations`, in the current schema, holds one row per applied migration of each
pair: `files_table`, `batches_table`, `number`, `name`, `checksum` (SHA-256 of the rendered
statements), `min_compatible`, `adopted_from` and `applied_at`. `migrate` refuses to run, and
changes nothing, when an applied migration's name or checksum differs from the binary's (an
edited migration), when the history skips a number, when the database has a migration that is
breaking for this binary, and when tables of the pair exist without a history and match no
earlier build (below). A files or batches table belongs to one pair: using it with a different
partner table is refused the same way.

### Version check and rolling upgrades

This version check applies to **Rust releases**. Go does not read the Rust migration
history or catalogs. An additive Rust migration does not establish compatibility with Go.

A binary supports migrations up to its latest, K. The database is at D, the highest applied
migration, whose row records `min_compatible`, M: the number of the latest breaking migration at
or below D. A serving process checks the handoff marker and reads D and M at start and on each `/ready`:

- D = K: serves.
- D > K and M ≤ K: every migration it lacks is compatible; it serves (a `debug` log line notes
  the newer schema).
- D < K, or no history: refuses to start with `run batch-gateway migrate`; `/ready` answers 503
  with that reason.
- M > K: refuses with `needs a binary supporting migration M or newer`.

So the previous release keeps serving while every migration of the new one is compatible: run
`migrate` with the new binary (the initContainer of the first new pod does), then roll the pods.
A release with a breaking migration needs every pod of the previous release stopped first. There
are no down migrations; roll back the binary alone only while every migration it lacks is
compatible, otherwise restore the database.

Migration 6 (`batch_quota_history`) is breaking even though its DDL adds a table: older
quota readers would omit charges preserved through a Go period. Stop all older Rust processes
before applying it. Use current binaries for the [Go/Rust transfer](runbooks/go-rollback.md).

### Credentials and grants

The serving processes need only `USAGE` on the schema and `SELECT, INSERT, UPDATE, DELETE` on
the tables. `migrate` needs `CREATE` on the schema, and owns the tables it creates; `ALTER` and
`CREATE INDEX` on a table need its owner. With a separate migration role:

```sql
CREATE ROLE batch_gateway_migrate LOGIN PASSWORD '...';
CREATE ROLE batch_gateway_app LOGIN PASSWORD '...';
GRANT USAGE, CREATE ON SCHEMA public TO batch_gateway_migrate;
GRANT USAGE ON SCHEMA public TO batch_gateway_app;
ALTER DEFAULT PRIVILEGES FOR ROLE batch_gateway_migrate IN SCHEMA public
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO batch_gateway_app;
```

Give the chart the migration URL in `migrations.postgresUrl.secretName` and the serving URL in
`secretFiles.BATCH_GATEWAY_POSTGRES_URL`. Tables created by an earlier build are owned by the
role that ran it: adopt them with that role, or `ALTER TABLE ... OWNER TO` the migration role
first.

### Adoption from earlier builds

Builds before migrations kept a version table per table group: `<files.table>_schema_version`
(1 or 2), `<batches.table>_schema_version` (1 to 3) and `<batches.table>_wrk_version` (1 or 2).
When the pair has no history and such tables exist, `migrate` adopts them in one transaction
under the lock those builds took at startup: it checks each group against the contract of its
version, creates absent groups, applies the upgrades those builds ran at startup (files 1: the
usage ledger, filled with each tenant's `sum(bytes)`; batches 1: the trace context columns;
batches 1 and 2: `takeovers`, 0 for existing rows; worker 1: the ledger's dispatch columns),
checks every table, drops the version tables and records 0001 with `adopted_from` (for example
`files 1, batches 3, worker 2`). Migration 0002 then builds the dispatch order index
concurrently, or skips it when the earlier build already made it. Rows are kept; lines ingested
before the upgrade keep no prompt hash and are read from the input file itself, so a batch in
flight across the upgrade finishes in ordinal order. A table group with only some of its
tables, a version this build does not know, or a table breaking its contract is refused and left
untouched.

Stop every process of the earlier build before migrating. One still running writes files rows
without the usage ledger (see [Storage quota ledger](#storage-quota-ledger)), and one that
starts again recreates its version tables (the next `migrate` drops them).

### Writing a migration

1. Append a `Migration` to `MIGRATIONS` in `crates/batch-gateway-postgres/src/migrations.rs`
   with the next number. Never edit, renumber or remove an applied one: its checksum is
   recorded.
2. Mark it `Compatible` only when the previous release keeps working against the result: new
   tables, nullable columns, columns with a constant default, non-unique indexes. Dropping,
   renaming, retyping, `NOT NULL`, new constraints and unique indexes, and new meanings or
   values for existing columns are `Breaking`.
3. Build an index on an existing table with `Step::CreateIndexConcurrently` in an `Autocommit`
   migration; every SQL step of an autocommit migration must be repeatable (`IF [NOT] EXISTS`).
   Keep everything else in `Transaction` migrations.
4. Update the table contracts in the `schema` modules and the statements reading the new
   columns, then add an integration test that migrates a pair holding rows.
5. `cargo test -p batch-gateway-postgres migrations` runs the lint over every migration.

The lint rejects, in compatible migrations: `DROP`, `RENAME`, `TRUNCATE`, `ALTER ... TYPE`,
`SET DATA TYPE`, `SET NOT NULL`, an added `NOT NULL` column without `DEFAULT`, added table
constraints (`CONSTRAINT`, `PRIMARY KEY`, `UNIQUE`, `FOREIGN KEY`, `CHECK`, `EXCLUDE`) and unique
indexes; in every migration after the baseline: `CREATE INDEX` on a table the migration does not
create; in autocommit migrations: SQL steps without `IF [NOT] EXISTS`; `CONCURRENTLY` outside
autocommit migrations. It reads words, not SQL semantics, so it misses: a new value written into
an existing column that older binaries cannot parse, a backfill that changes what rows mean,
DDL inside `DO` blocks or functions, table rewrites and long locks of statements it allows
(a volatile default, a `CHECK` added inline with a column); it does not check `Breaking`
migrations at all. Review those by hand.

## Embedded in praxis

The `batch_gateway_files` and `batch_gateway_batches` filters serve the HTTP API inside
praxis-ai; [the filter README](../crates/praxis-batch-filters/README.md) covers building,
configuration and every behaviour difference. What runs where:

- praxis-ai: the two filters, each with the `api` limits and the shared sections (`tenancy`,
  `postgres`, `store`, `files`, `batches`, `sealing`), plus praxis `request_id` and
  `trace_context` before them.
- `batch-gateway` with roles `worker` and `gc` (chart: `deployments.api.enabled: false`) against
  the same Postgres database and tables, the same store, and keys that open what the filters
  seal.
- llm-d-async and its broker, as above.

Raise praxis `body_limits.max_request_bytes` and `max_buffer_bytes` to at least
`files.max_file_bytes + files.max_form_overhead_bytes`, and `max_response_bytes` to the largest
file served. Uploads are buffered whole in memory, so size the praxis pods for concurrent
uploads at `max_file_bytes` each. Services start on the first request; while Postgres or the
store is unreachable requests get 503 and the next start is tried after 5 seconds. API metrics
appear on the praxis admin `/metrics`; worker and gc metrics on the `batch-gateway` process.

## Progress alerts and recovery

See the [recovery runbooks](runbooks/recovery.md) for stalled work, missing snapshots,
expired batches, file cleanup and GC sweep alerts, including safe restart procedures.
