# Direct HTTP batch serving

## Overview

Run the Rust batch worker against an OpenAI-compatible HTTP endpoint without EPP,
llm-d-async, Redis or a SQL inference queue. The endpoint can be vLLM itself, a
Service in front of model replicas, or an existing inference gateway. The Files
and Batch APIs remain asynchronous: clients still upload JSONL and poll a batch.
Only the worker-to-inference hop changes.

```mermaid
flowchart LR
  client --> api[Standalone / Praxis / Envoy API]
  api --> pg[(Postgres)]
  api --> store[(Shared file store)]
  worker[Rust worker] --> pg
  worker --> store
  worker -->|HTTP POST| model[Model server or inference gateway]
  gc[Rust GC] --> pg
  gc --> store
```

Postgres, shared file storage, sealing keys and GC are still required. Gateway
usage accounting and durable batch budgets work with direct results. An EPP
fairness policy does not run when requests go directly to a model server.

## Prerequisites

Use the image, database, storage, credentials and namespace setup in the
[standalone guide](../batch-serving/README.md). Skip its Redis Secret and
llm-d-async deployment. The inference endpoint must accept the batch's model name
and endpoint path. This path is tested locally with real PostgreSQL and HTTP
servers; direct mode has not yet been qualified on Waldorf.

## Deploy

In your copy of `batch-serving/values.yaml`, delete
`secretFiles.BATCH_GATEWAY_WORKER_REDIS_URL` and replace the entire
`config.worker.transport` and `config.worker.routing` mappings:

```yaml
config:
  worker:
    routing:
      default_route:
        destination: inference
      fairness_id_from_tenant: false  # optional when there is no EPP
    transport:
      kind: direct
      global_concurrency: 100
      per_endpoint_concurrency: 10
      aimd:
        enabled: true
        min: 5
        backoff_factor: 0.5
        additive_increase: 1
      endpoints:
        inference:
          url: http://model-server.model-namespace.svc:8000
          timeout_ms: 300000
          max_retries: 0
          initial_backoff_ms: 1000
          max_backoff_ms: 60000
          max_response_bytes: 67108864
```

These are Go's concurrency, AIMD and HTTP retry defaults. Set `max_retries` above
zero to enable retries. `per_endpoint_concurrency` must not exceed
`global_concurrency`, as in Go. For a smaller fixed pool, set `aimd.enabled: false`; for a
smaller adaptive pool, lower `aimd.min` along with `per_endpoint_concurrency`.
For separate model destinations, replace `default_route` with an explicit map:

```yaml
routing:
  models:
    served-model-a: {destination: server-a}
    served-model-b: {destination: server-b}
```

Define both aliases under `transport.endpoints`. As with Go, use a single default
destination or explicit models, never both. Unknown models in the explicit map
produce a line-level `model_not_found`. `destination` is an alias for `queue` in
the shared routing schema. A base URL may contain a path prefix; the batch
endpoint is appended to it. URLs cannot contain credentials, query or fragment.

For authenticated inference, mount a Secret using the chart's `extraVolumes`
and `extraVolumeMounts` and set the endpoint's `api_key_file` to its token path.
An inline `api_key` is supported but should not be placed in a ConfigMap. A
configured bearer token overrides forwarded Authorization, as in Go. Private TLS
uses `ca_cert_file`; mTLS also uses `client_cert_file` and `client_key_file` (PEM
PKCS#8). Credentials and certificates are loaded when the worker starts.

If NetworkPolicy is enabled, allow worker egress to the model pods and their
actual listening port through `networkPolicy.egress`, in addition to Postgres,
storage, DNS and telemetry. Remove obsolete broker rules. Keep the authenticated
API ingress and tenant identity rules from the base guide.

Install using the standalone guide's Helm commands and these edited values. Do
not install its `llm-d-async.yaml`. The [Praxis](../praxis/README.md) and
[Envoy](../envoy/README.md) API deployments can use these same worker/GC settings;
[Praxis batch quotas](../praxis-quota/README.md) still settle from recorded usage.

## Algorithms and recovery

The implementation follows Go's `dispatcher_aimd.go`, `semaphore/aimd.go` and
`pkg/clients/http/http_client.go`:

- Acquire endpoint capacity before global capacity. Hold both through retries.
  Aliases with identical endpoint configurations share one connection pool and
  AIMD controller across batches in the worker process. The global semaphore is
  per batch pipeline, as in Go. Concurrent batches multiply that global limit;
  worker replicas multiply the endpoint limits. Size both levels accordingly.
- Start at the per-endpoint maximum. After a window of consecutive successes
  equal to the current limit, add one slot (configurable), up to the maximum.
  A final 429/5xx, or success after a capacity retry, multiplies the limit by 0.5
  (configurable), floors it, and clamps to the minimum. Network/parse errors and
  TTL-expired shedding do not change AIMD.
- Retry network failures, 429 and 5xx. Do not retry 429/503 marked
  `x-llm-d-request-dropped-reason: rejected-ttl-expired`. Respect Retry-After on
  429/503, clamped to the configured retry interval. Without that header, 429
  starts at three times the initial interval; 502/503/504 halve the exponential
  interval cap. Backoff doubles with 0.5–1.5 jitter and a final min/max clamp.
- Cancellation, the absolute batch deadline, shutdown and loss of ownership stop
  local HTTP work, including permit waits and retry sleeps. The remote server
  may continue computation after its connection closes.
- Keep requests `assigned` until their result checkpoint commits. A worker crash
  before commit can repeat inference. A committed result is never redispatched;
  the output and usage ledger record each line once. A transient checkpoint
  failure retries persistence using the retained response.

Intentional HTTP differences: redirects are disabled; decompressed responses are
bounded by `max_response_bytes` (64 MiB by default); transport/parse error messages
are sanitized. Direct responses preserve Go's status/body handling, including
`PARSE_ERROR` for non-object success JSON and `batch_expired` for TTL shedding.
Direct trace context always travels in HTTP headers, including with `compat: go`.

**Changing between queued and direct dispatch requires draining first.** Stop
admissions, let existing batches become terminal, stop all workers, update every
worker's configuration, restart and reopen admissions. Do not mix modes on the
same active batch catalog. In-flight queued requests cannot be adopted by direct
workers. This does not perform a Go/Rust stored-state migration; use the separate
[maintenance-window transfer](../../../docs/runbooks/go-rollback.md) for that.

## Verify

Run the base guide's `smoke.sh` through your selected API and confirm both lines
complete with output and usage. Confirm worker logs have no broker connection
attempts. Watch `batch_gateway_worker_direct_requests_total` and the
`batch_processor_aimd_*` metrics, labeled by destination alias. Existing durable
progress alerts and the [recovery runbook](../../../docs/runbooks/recovery.md)
continue to apply.

From the repository root, the local parity/recovery suite is:

```sh
go test ./pkg/clients/http ./internal/util/semaphore -run TestDirectDispatchParity -count=1
cargo test --manifest-path rust/Cargo.toml -p batch-gateway-worker --features failpoints --lib --test direct
```

The Rust integration tests start PostgreSQL in a container, or use
`BATCH_GATEWAY_TEST_POSTGRES_PORT` with a disposable localhost PostgreSQL instance
(user/password `postgres`). They create isolated databases. No inference broker
or GPU is used. Shared fixtures check both Go and Rust; integration cases cover
HTTP retries, auth precedence, shared limits, malformed/oversized responses,
timeouts, cancellation, deadlines, shutdown, database retries, and crashes before
and after checkpointing.

The [full differential suite](../../../difftest/direct/README.md) runs the actual
Go and Rust APIs/workers across 91 HTTP, routing, concurrency, AIMD, TLS, validation
and lifecycle cases, plus a live negative control. Its exact exceptions include
server-side TTL shedding: Go completes the batch with a `batch_expired` line;
Rust marks the batch expired. Both preserve the same line error and failed count.

## Cleanup

Uninstall the gateway release using the base guide. The model server is an
external dependency and is left running. Retain or remove the database, bucket
and Secrets according to the same retention policy as the other deployment modes.
