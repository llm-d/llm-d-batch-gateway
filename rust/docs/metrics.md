# Metrics

The Rust gateway runs the API server, the worker and the garbage collector in one process and
exposes every metric on the observability listener (`GET /metrics`, default port 9090). The Go
gateway splits the same work over three processes: the apiserver (`:8081/metrics`), the
batch-processor (`:9090/metrics`) and batch-gc (`metrics_addr`, `:9091` in the difftest).

The registry is a `prometheus::Registry` created in `Metrics::new` and passed to each role
(`WorkerMetrics::new(metrics.registry())`); there is no global registry. Families are registered
once, at startup.

## Policy

1. **Same concept, same metric.** Where Go and Rust count the same fact, Rust exports the Go
   family with an identical name, type, label names, label values, buckets and semantics. No
   `batch_gateway_` prefix: Go's families have none, and its dashboards, alerts
   (`charts/batch-gateway/templates/prometheus-rule.yaml`) and guide (`docs/guides/metrics.md`)
   query the bare names.
2. **No such concept, not applicable.** Go families that describe machinery the Rust gateway does
   not have (there is no reconciler or local work dir)
   are not exported. The mapping table names the reason and the nearest Rust metric.
3. **Rust-only facts keep `batch_gateway_*` names.** They never duplicate a Go family: one fact
   is exported once. The worker's `batches_completed/failed/expired/cancelled`,
   `leases_lost` and `active_batches` series were removed for that reason; their facts are
   `batch_job_e2e_latency_seconds_count{status}`, `jobs_processed_total{result}` and
   `active_workers`.
4. **No tenant label.** Paths are route templates (`/v1/batches/{batch_id}`), never raw paths.
   The `model` label carries the model named in the request body, like Go's: it is bounded by the
   routing table for routed lines and unbounded for lines naming an unknown model (they are
   counted in `request_errors_by_model_total{model}` exactly as Go counts them). This matches Go
   on purpose.

## Mapping

Go metric (process) to Rust status. "Identical" means name, type, labels, label values,
buckets and the moment it moves are the same; deviations in what can happen are listed under
[Semantics](#semantics).

| Go metric | Type | Labels | Buckets | Rust status |
| --- | --- | --- | --- | --- |
| `http_requests_total` (apiserver) | counter | `method`, `path`, `status` | | Identical |
| `http_request_duration_seconds` (apiserver) | histogram | `method`, `path`, `status` | default (0.005 to 10) | Identical |
| `http_requests_in_flight` (apiserver) | gauge | `method`, `path` | | Identical |
| `jobs_processed_total` (processor) | counter | `result`, `reason` | | Identical |
| `job_processing_duration_seconds` (processor) | histogram | `size_bucket` | exp(0.1, 2, 15) | Identical |
| `job_queue_wait_duration_seconds` (processor) | histogram | none | exp(0.1, 2, 10) | Identical |
| `total_workers` (processor) | gauge | none | | Identical: `worker.max_concurrent_batches` |
| `active_workers` (processor) | gauge | none | | Identical: batches the worker is running |
| `request_errors_by_model_total` (processor) | counter | `model` | | Identical |
| `model_request_execution_duration_seconds` (processor) | histogram | `model` | exp(0.1, 2, 15) | Identical |
| `batch_request_prompt_tokens_total` (processor) | counter | `model` | | Identical |
| `batch_request_generation_tokens_total` (processor) | counter | `model` | | Identical |
| `batch_job_e2e_latency_seconds` (processor) | histogram | `status` | exp(1, 3, 12) | Identical |
| `batch_cancellation_total` (processor) | counter | `phase` | | Identical (`finalizing` never occurs) |
| `file_storage_operations_total` (all) | counter | `operation`, `component`, `status` | | Identical (`retry`, `delete_prefix` never occur) |
| `processor_inflight_requests` (processor) | gauge | none | | Not exported; queued concurrency belongs to llm-d-async. Direct mode has no inflight gauge yet; nearest `batch_gateway_worker_requests_enqueued_total`, `batch_gateway_worker_results_recorded_total` |
| `processor_max_inflight_concurrency` (processor) | gauge | none | | Not exported; direct mode uses per-batch `global_concurrency`; queued mode uses llm-d-async's limit |
| `model_inflight_requests` (processor) | gauge | `model` | | Not exported; nearest `model_request_execution_duration_seconds` |
| `plan_build_duration_seconds` (processor) | histogram | `size_bucket` | exp(0.1, 2, 15) | Not applicable: input goes into the Postgres dispatch ledger, there is no plan; nearest `batch_gateway_worker_lines_ingested_total` |
| `batch_startup_recovery_total` (processor) | counter | `status`, `action` | | Not applicable: no local work dir to recover; a restarted worker resumes from the ledger after a lease claim (`batch_gateway_worker_batches_claimed_total`) |
| `batch_processor_aimd_concurrency_limit` (processor) | gauge | `endpoint` | | Direct mode: current endpoint limit; absent in queued mode |
| `batch_processor_aimd_decreases_total` (processor) | counter | `endpoint`, `signal` | | Direct mode only |
| `batch_processor_aimd_increases_total` (processor) | counter | `endpoint` | | Direct mode only |
| `batch_reconciler_orphans_recovered_total` (gc) | counter | `action` | | Not applicable: lease expiry plus claims recover orphans; nearest `batch_gateway_worker_batches_claimed_total` |
| `batch_reconciler_cycle_duration_seconds` (gc) | histogram | none | exp(0.1, 3, 10) | Not applicable: no reconciler; nearest `batch_gateway_gc_runs_total` |
| `batch_reconciler_cas_conflicts_total` (gc) | counter | none | | Not applicable: lease fencing replaces the compare-and-swap |
| `batch_reconciler_stale_cleanup_total` (gc) | counter | none | | Not applicable (Go never increments it either) |
| `batch_reconciler_errors_total` (gc) | counter | none | | Not applicable: gc sweep failures are `batch_gateway_gc_runs_total{result="error"}` |
| `go_*`, `process_*`, `promhttp_*` (all) | | | | Not exported: client_golang's runtime, process and handler collectors. The `prometheus` crate's `process` feature could add `process_*` (it pulls in `procfs`); not enabled |

### Go label values and when each family moves

- `http_*`: recorded by the apiserver request middleware around every route of the API mux,
  `path` = the route pattern. The catch-all not-found route has pattern `/`, so an unknown path
  and a wrong method on a known path are both `path="/"`, `status="404"`. The observability mux
  is not instrumented. The request finishes when the handler returns.
- `jobs_processed_total{result,reason}`: `result` is one of `success`, `failed`, `skipped`,
  `re_enqueued`, `expired`, `lost_ownership`; `reason` is one of `none`, `system_error`,
  `guard_shutdown`, `db_transient`, `db_inconsistency`, `not_runnable_state`,
  `expired_dequeue`, `expired_execution`. Completed and cancelled jobs are `success/none`.
- `job_processing_duration_seconds{size_bucket}`: from the start of `runJob` to its end for jobs
  that ran (not for jobs expired or cancelled at dequeue, nor for preprocessing failures).
  `size_bucket` is `100`, `1000`, `10000`, `30000` or `large` (line count below each bound).
- `job_queue_wait_duration_seconds`: at every dequeue, time since the batch's `created_at`.
- `request_errors_by_model_total{model}`: at preprocessing for a line naming an unregistered
  model, and in the result checkpointer for every committed result that is not a success
  (status outside 200 to 299, or an error).
- `model_request_execution_duration_seconds{model}`: for every drained result of a request the
  process submitted, time since submission.
- `batch_request_*_tokens_total{model}`: for successful results only, from
  `usage.prompt_tokens` and `usage.completion_tokens`; skipped when neither is a number or either
  is negative, a missing one counts as zero.
- `batch_job_e2e_latency_seconds{status}`: at the terminal transition, time since `created_at`;
  `status` is `completed`, `cancelled`, `expired` or `failed`.
- `batch_cancellation_total{phase}`: `queued`, `in_progress` or `finalizing`, recorded by the
  processor when it handles a cancel. A queued batch the apiserver cancels directly records
  nothing.
- `file_storage_operations_total{operation,component,status}`: only when
  `file_client.retry.max_retries > 0`. `operation` is `store`, `retrieve`, `delete`,
  `delete_prefix`; `component` is `apiserver`, `processor`, `garbage-collector`; `status` is
  `success`, `retry` (each retried attempt) or `exhausted` (retries used up). Permanent errors
  (not found) and streamed reads record nothing.

### Rust-only metrics

| Metric | Type | Labels | Moves when |
| --- | --- | --- | --- |
| `batch_gateway_file_upload_bytes_total` | counter | | upload bytes are received |
| `batch_gateway_file_download_bytes_total` | counter | | download bytes are sent |
| `batch_gateway_default_tenant_requests_total` | counter | | a request without the tenant header is served as the default tenant |
| `batch_gateway_gc_runs_total` | counter | `sweep` (`files`, `stranded_ledgers`, `orphaned_outputs`), `result` (`ok`, `error`) | a gc sweep pass ends |
| `batch_gateway_gc_items_total` | counter | `sweep`, `outcome` (`expired`, `abandoned`, `claimed`, `purged`, `superseded`, `deferred`, `swept`, `attempts`, `deleted`) | a gc sweep pass handled items |
| `batch_gateway_worker_batches_claimed_total` | counter | | the worker claims a batch lease |
| `batch_gateway_worker_lines_ingested_total` | counter | | input lines are written to the dispatch ledger |
| `batch_gateway_worker_direct_requests_total` | counter | | logical direct HTTP executions started, excluding HTTP retries; re-execution after a crash counts again |
| `batch_gateway_worker_requests_enqueued_total` | counter | | requests are submitted to llm-d-async |
| `batch_gateway_worker_submits_unknown_total` | counter | | a submit's outcome is unknown |
| `batch_gateway_worker_submits_rejected_total` | counter | | the transport rejects a submit |
| `batch_gateway_worker_lines_failed_unrouted_total` | counter | | a line names a model no queue routes |
| `batch_gateway_worker_results_received_total` | counter | | a result delivery is read |
| `batch_gateway_worker_results_recorded_total` | counter | | a result is checkpointed |
| `batch_gateway_worker_results_discarded_total` | counter | | a duplicate, stale or unknown result is dropped |
| `batch_gateway_worker_results_unparsable_total` | counter | | a result delivery cannot be parsed |
| `batch_gateway_worker_bodies_spilled_total` | counter | | a response body is spilled to the object store |
| `batch_gateway_worker_output_files_created_total` | counter | | an output or error file is created |
| `batch_gateway_worker_pass_through_headers_dropped_total` | counter | | an opened pass-through header is not on the allowlist |
| `batch_gateway_worker_listener_connected` | gauge | `listener` (`batches`, `results`) | a Postgres `LISTEN` session of the worker connects (1) or drops (0); absent when the listener is off (`worker.batch_notifications`, `worker.transport.result_notifications`). At 0 the worker still polls; claims and cancellations wait for their poll intervals |

## Semantics

Where the Rust machinery differs, the Go family keeps its meaning as follows.

- **HTTP.** A wrong method on a known path is `405` under the route template, where Go counts a
  `404` under `/` (the status difference is an intended API difference). `GET /health` on the API
  listener is labeled `/health`; Go has no health route on its API port. A streamed response
  (file content) counts as finished when its body ends or the client goes away, which is when Go's
  handler returns.
- **Jobs.** One batch run of the worker is one job. `success/none` for completed and cancelled,
  `failed/system_error` for failed, `expired/expired_execution` or `expired/expired_dequeue`
  depending on whether the batch had started, `lost_ownership/none` when a lease renewal fails,
  `re_enqueued/guard_shutdown` when the worker stops with the batch unfinished (the lease is
  released for another worker), `skipped/not_runnable_state` when the claimed batch was already
  terminal. `db_transient` and `db_inconsistency` do not occur: the worker retries retryable
  backend failures with backoff within the run and fails the batch (`failed/system_error`) once
  the retry budget is spent. Processing time runs from the claim to the end of the run for batches that
  started; queue wait is observed at every claim.
- **Execution time.** Measured from the submit to llm-d-async to the result delivery, once per
  submission. A request without a result when its batch run ends (cancelled, expired, lost) is
  observed as cut off at that moment, as Go drains its in-flight requests. Time spent queued in
  llm-d-async is included; in Go's async mode the same holds.
- **Request errors.** Counted per model when a non-success result is recorded and when a line
  fails before dispatch (unrouted model, unreadable input, unopenable headers, submit attempts
  used up).
- **Cancellation.** `finalizing` never occurs: the API does not accept a cancel of a finalizing
  batch. A queued batch is cancelled by the API directly and records nothing, as in Go.
- **File storage.** Every byte store operation of a role is counted through the core
  `ObservedFileStore` (`batch_gateway_core::files::store::observed`) with that role's component:
  `apiserver` for the API, `processor` for the worker, `garbage-collector` for the gc role.
  `store` counts a committed write, `retrieve` an opened read, `delete` a deletion. The object
  store client retries transient failures itself and does not report attempts, so `retry` never
  occurs and `exhausted` counts the transient failures left after its retries. `delete_prefix` never occurs. Two mechanics differ from Go and
  show in the counts: the API marks a deleted file and the gc role deletes its bytes (Go's
  apiserver deletes them in the request), and the worker writes each output and error file once
  (Go's processor stores and reads back one object per result and deletes them by prefix).

In direct mode, execution timing starts after both concurrency permits are acquired
and includes HTTP retries. It ends when the response is handed to result persistence. The three `batch_processor_aimd_*`
families use the configured destination alias as `endpoint`; aliases sharing identical
settings use the first routed alias. Decrease `signal` is `429`, `5xx` or `capacity_retry`,
as in Go. Limits are per process. Queue enqueue/receive counters remain zero in this mode.

## Durable progress

Processes running the GC role independently collect a shared PostgreSQL snapshot every
30 seconds (`observability.progress.interval`), bounded by a 10-second outer timeout,
a five-second SQL statement timeout and a one-second lock timeout. Scrapes read cached
metrics and never query PostgreSQL. Set `observability.progress.enabled: false` to disable
this collector. The query visits active batches and due file cleanup candidates through
existing partial-index predicates; cost grows with active/due work, not terminal history.

| Family (all prefixed `batch_gateway_`) | Labels | Meaning |
| --- | --- | --- |
| `active_batches` | status | Nonterminal batches |
| `oldest_progress_age_seconds` | status | Oldest time since status or request counts advanced |
| `pending_requests` | status | Known unfinished requests; ingest may not yet know the total |
| `unowned_batches` | status | Nonterminal batches without a live lease |
| `oldest_unowned_age_seconds` | status | Oldest time since a batch became claimable |
| `overdue_batches` | status | Nonterminal batches past their deadline |
| `cleanup_pending_files` | reason | Due cleanup candidates, including leased work |
| `oldest_cleanup_age_seconds` | reason | Oldest time since cleanup became due |
| `progress_collection_success` | none | Last collection succeeded (zero before first success) |
| `progress_last_success_timestamp_seconds` | none | Last complete snapshot time (zero initially) |
| `progress_collection_errors_total` | none | Failed/timed-out snapshots (counter) |
| `gc_last_success_timestamp_seconds` | sweep | Last successful sweep completion (zero initially) |

All except the error counter are gauges. Status is one of `validating`, `in_progress`,
`finalizing`, `cancelling`; reason is `abandoned`, `expired`, `deletion`. Empty successful
snapshots publish zero counts and ages for every category. Failed reads preserve the last
good values and timestamp, so freshness must gate interpretation. These are shared-catalog
values: **use `max by (status)` or `max by (reason)`, never sum across GC replicas**, and
scope queries to one release/namespace. Exclude each stale instance before aggregating.

Migration 0003 adds nullable durable clocks and triggers, without backfilling historical
rows. Older writers also maintain these clocks during compatible rolling upgrades.
Lease renewals, cleanup retries and replayed counter values do not reset progress.
Legacy active batches fall back to lifecycle timestamps; legacy cleanup rows use their
existing lease time until the first retry freezes that baseline. No metric exposes tenant
IDs, batch IDs, credentials or bodies. These gauges measure durable work, not Redis queue
depth, model execution progress or an exactly-once inference guarantee.

## Dashboards and alerts

`deploy/chart/batch-gateway` ships Grafana dashboards when `grafana.dashboards.enabled` is set
(off by default): one ConfigMap labeled for the Grafana sidecar with the Go chart's three
dashboards under `batch-gateway-rust-*` uids. Panels on identical families are unchanged. Panels
on not-applicable families are replaced with the nearest Rust metrics:

| Go panel | Rust panel |
| --- | --- |
| Inflight Concurrency Utilization | Dispatch Throughput (enqueued / recorded) |
| Per-Model Inflight Requests | Submit Failures (unknown / rejected / unrouted) |
| Plan Build Duration | Lines Ingested (rate) |
| File storage operations (retry) | File storage operations (exhausted) |
| Startup Recovery | Batch Claims (claimed, lost ownership) |
| AIMD Concurrency Limit per Endpoint | Result Deliveries (received / discarded / unparsable) |
| AIMD Signals | Output Files and Spilled Bodies (rate) |
| GC: Orphans Recovered (rate, cumulative) | Items Handled (rate, cumulative) by sweep and outcome |
| GC: Cycle Duration | Sweep Passes (rate) by sweep and result |
| GC: Errors & CAS Conflicts | Sweep Errors (rate) |
| GC: Stale In-Flight Cleanup | File Deletions (rate) |

The Go chart's alert rules on `job_queue_wait_duration_seconds`, `jobs_processed_total`,
`total_workers` and `active_workers` apply unchanged. Its `batch_reconciler_errors_total` rule
has no Rust counterpart; the equivalent signal is `batch_gateway_gc_runs_total{result="error"}`.
The Rust chart ships six opt-in durable progress and recovery alerts through
`prometheusRule.enabled`. See [recovery runbooks](runbooks/recovery.md) for thresholds,
scrape discovery, tuning and operational procedures.

## Praxis

`praxis-batch-filters` runs the API inside praxis-ai and records the API server families through
the `metrics` facade (the version praxis depends on, 0.24, so one copy is linked) into the
Prometheus recorder praxis installs and serves on its admin `metrics_address` at `/metrics`. The
recorder is process-global by design and belongs to praxis: the filters install nothing and keep
no statics. Recorded with the standalone binary's names, label names and label values:

| Family | Type in praxis | Moves when |
| --- | --- | --- |
| `http_requests_total{method,path,status}` | counter | a request to one of the nine operations, or a known path with a wrong method (405), is answered |
| `http_request_duration_seconds{method,path,status}` | summary | as `http_requests_total` |
| `http_requests_in_flight{method,path}` | gauge | from the praxis request-head phase until the request is answered |
| `file_storage_operations_total{operation,component,status}` | counter | the embedded Files service stores, retrieves or deletes an object; `component="apiserver"` |
| `batch_gateway_file_upload_bytes_total` | counter | file part bytes of an upload are parsed |
| `batch_gateway_file_download_bytes_total` | counter | download bytes are sent |
| `batch_gateway_default_tenant_requests_total` | counter | a request without the tenant header is served as the default tenant |

What differs from the standalone binary:

- **Buckets.** praxis builds its `PrometheusBuilder` with bucket overrides only for its body-size
  histograms, and a histogram without buckets renders as a summary (quantiles, `_sum`,
  `_count`). A filter cannot set buckets, since only the code that builds the recorder can. So
  `http_request_duration_seconds` is a summary with the same labels, count and sum, and no
  `_bucket` series. The fix is on the praxis side: in
  `praxis_protocol::http::metrics::install_prometheus_recorder`, add
  `.set_buckets_for_metric(Matcher::Full("http_request_duration_seconds".into()), &[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0])`
  (or a configurable per-metric bucket map in praxis's `metrics` config section).
- **Registration.** praxis-ai builds its filters before it installs the recorder, so the filters
  register their help texts and the zero-valued counters without labels when their services
  start, on the first request that needs them. Until then those families are absent.
- **Requests praxis answers.** A request praxis rejects before the filter's request phase (a
  body over `body_limits`, 413) is in the in-flight gauge while its body is read but is not
  counted; praxis counts it in `praxis_http_requests_total`. Unknown paths pass down the chain,
  so there is no `path="/"` series. There is no `/health` route.
- **Timing.** A request starts in the request-head phase, before praxis buffers its body, and
  ends when its JSON response is built or its download ends, as in the binary.
- **No worker or gc.** The filters serve HTTP only, so the worker and gc families (and
  `file_storage_operations_total` for `processor` and `garbage-collector`) come from the
  `batch-gateway` process running those roles, on its own metrics listener.
- **praxis's own families** (`praxis_*`) are exported alongside.

The difftest compares the filters with Go through Vector scraping the praxis admin listener
(`just praxis-serve`, `just diff-up-praxis`, `just difftest-praxis`; see `difftest/README.md`).
Entries for the differences above carry `"right_kind": "praxis"` in `difftest/allowlist.json`;
the `http_request_duration_seconds` delta entries and the gc entries carry `"standalone"`: against
praxis a family whose type differs is not compared per scenario (its counts equal
`http_requests_total`, which is), and no gc runs.

## Verification

- Unit tests in `crates/batch-gateway/src/metrics.rs`, `crates/batch-gateway-worker/src/metrics.rs`
  check names, types, labels and buckets; `crates/batch-gateway-core/src/files/store/observed.rs`
  checks the store label values and which failures count as `exhausted`.
- `crates/batch-gateway/tests/server.rs` checks HTTP labels, `405` and `/` labels, streamed
  downloads and `file_storage_operations_total` per role against a running gateway.
- `crates/batch-gateway-worker/tests/end_to_end.rs` checks jobs, queue wait, processing, e2e
  latency, cancellations, request errors, execution time and token totals against real vllm-vcr
  responses on both transports.
- `crates/praxis-batch-filters/tests/praxis_e2e.rs` checks every family above, its labels,
  counts and type in a real praxis-ai binary's `/metrics`.
- The difftest (`difftest/README.md`) records both gateways with Vector and compares families,
  per-scenario deltas and gauges on every run.

## Durable batch token usage

The Batch object's optional `usage` is computed from canonical successful (2xx) responses
while finalizing output files, then committed atomically with the terminal status and file
references. It survives process restarts and ledger cleanup; retries and ownership takeovers
recompute the total, so duplicate results do not add tokens twice. Retrieve and list return
this same stored value. It is absent while a batch is running and for historical batches
that completed before this feature; migration 4 does not backfill them.

Chat Completions (`prompt_tokens`/`completion_tokens`), Responses
(`input_tokens`/`output_tokens`), and Embeddings (`prompt_tokens`/`total_tokens`) usage are
normalized to the Batch schema's input, output, total, cached-input and reasoning-output
counts. Missing optional detail counts default to zero. If any successful response has
missing or invalid usage, an unavailable spilled body, or overflowing totals, the aggregate
is omitted rather than publishing a partial total. Failed requests are excluded; batches
with no successful responses also omit usage. Cancelled, expired and failed batches can
report usage from the successful responses they published before termination.

These totals describe recorded output, not billing or every backend execution: a request
re-executed after an ambiguous transport failure may have consumed additional tokens.
Prometheus per-model token counters remain operational process counters and are independent
of the durable Batch value.

A gateway policy engine such as Praxis can use this value to settle a tenant's token
reservation after terminal completion. Admission still needs its own reservation or
concurrency limit while usage is unknown. Settlement must be idempotent by trusted tenant
and batch ID, must handle cancelled/expired/failed batches, and must not interpret omitted
usage as zero. The [Praxis batch quota adapter](../deploy/guides/praxis-quota/README.md) implements this
reservation/settlement path with a separate durable PostgreSQL budget.
