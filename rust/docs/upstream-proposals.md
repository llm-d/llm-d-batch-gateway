# Upstream proposals

Changes in llm-d-async and praxis that would remove workarounds in the Rust batch gateway or
close items in [known-gaps.md](known-gaps.md). Each section is self-contained so it can be
pasted into an issue. The shared wire-contract work is tracked upstream below; the other
sections remain local follow-up proposals.

llm-d-async paths are relative to the llm-d-async repository and were checked at tag `v1.1.0`
and on `main`; the two trees have the same code under `cmd/`, `pkg/server/`, `pkg/redis/`,
`pkg/sqlflow/`, `producer/`, `producer-sql/` and `api/`, so every item applies to both. praxis
paths are relative to praxis (rev `89d8002`) or praxis-ai (rev `2fe772e`). Paths under `rust/`
are in this repository.

## llm-d-async

### Shared wire schema and upstream Rust client

The companion [RFC #635: shared v1 wire schema and multi-language clients](https://github.com/llm-d/llm-d-async/issues/635)
and [draft PR #636: schemas, fixtures and Rust wire types](https://github.com/llm-d/llm-d-async/pull/636)
propose an upstream home for the contract mirrored by this gateway's
[`llm-d-async-producer`](../crates/llm-d-async-producer/src/lib.rs).

The first phase keeps the v1 JSON encoding and adds versioned JSON Schema, golden fixtures,
and a small runtime-independent Rust wire crate. The second phase proposes an upstream Rust
producer with Redis and SQL processor interoperability tests. Binary Protobuf and ProtoJSON
are outside the v1 plan.

The gateway has not adopted that crate yet: its wire types, Redis scripts and SQL operations
remain local. Adoption should preserve raw payload handling, null/omitted-field and legacy
result decoding, open enums, trace and tenant metadata, and secret-redacting diagnostics.
Wire conformance complements real processor tests for submit, cancel, receive, acknowledge,
lease renewal and recovery on both transports. It does not resolve the transport changes
listed below, such as token-scoped cancellation or the Redis enqueue-guard ordering.

### SQL transport: a function to renew a result lease

**Problem.** A consumer that leases results with `async_claim_results` cannot extend the lease.
Recording a large batch of results can take longer than the lease, and then another consumer
receives the same results.

**Evidence.** The migrations (`producer-sql/sqlqueue/migrate/migrations/0001_initial_schema.sql`,
`0002_result_claims.sql`) define `async_claim_results` and `async_ack_result` and no renew
function. `producer-sql/producer.go` has `ReceiveResults` and `AckResult` but no renew; only
the Redis producer has `RenewResult` (`producer/redis_result_delivery.go`). The Rust producer
renews with its own `UPDATE async_results SET claim_expires_ms = ... WHERE seq = $1 AND
claim_owner = $2 AND claim_expires_ms > now` (`rust/crates/llm-d-async-producer/src/sql.rs`),
which depends on the column names of schema version 2.

**Proposal.** Add `async_renew_result(seq, claim_owner, lease_ms)` to the migrations, extending
an unexpired lease held by `claim_owner` on the database clock and returning whether it did,
and a `RenewResult` on the SQL producer.

### Processor requires Kubernetes configuration with metrics auth off

**Problem.** The processor exits at startup without a kubeconfig or in-cluster configuration,
even with `--metrics-endpoint-auth=false`, where it never talks to the Kubernetes API. Running
it outside Kubernetes (compose, tests) needs a fake kubeconfig.

**Evidence.** `pkg/server/runner.go`: `Run` calls `startMetricsServer` unconditionally, and
`startMetricsServer` begins with `ctrl.GetConfigOrDie()`. The flag (`pkg/server/options.go`) is
only read in `metricsServerOptions` to install the authentication filter. The Rust gateway's
tests and difftest stack mount a kubeconfig pointing at `127.0.0.1:1`
(`rust/crates/llm-d-async-producer/tests/interop.rs`, `rust/difftest/compose.yaml`), and its
deployment notes tell operators to give the processor a service account.

**Proposal.** Build the REST config only when `--metrics-endpoint-auth` is true.

### Redis: an ack handle for unparsable results

**Problem.** A malformed record on a Redis result list cannot be removed by the Go producer. It
comes back to the head of the list every lease TTL, forever.

**Evidence.** `producer/redis_result_delivery.go`: `receiveResultScript` claims a record it
cannot decode and returns `{-1, payload, claimID}`, but `ReceiveResult` drops the claim id and
owner and returns `ErrUnparsableResult` with no `ResultDelivery`, so there is nothing to ack.
`producer/producer.go` documents that the record stays leased for redelivery. The SQL producer
already turns a bad payload into an ackable `INFERENCE_ERROR` result. The Rust producer runs a
copy of the same scripts and returns the lease with the parse error
(`rust/crates/llm-d-async-producer/src/redis_sortedset.rs`, `Delivery` in `producer.rs`), so the
worker records the line as `invalid_response` and acks the record.

**Proposal.** Return a `ResultDelivery` (claim id and owner) alongside `ErrUnparsableResult`,
or a dedicated error type carrying one, so callers can ack or dead-letter the record.

### Redis: bulk submit and receive

**Problem.** The Redis producer submits one request and receives one result per round trip, so
a producer with thousands of lines pays one network round trip per line each way.

**Evidence.** `producer/producer.go`: the interface has `SubmitRequest(ctx, req)` and
`ReceiveResult` returns one delivery. `producer/redis_sortedset_producer.go`: `SubmitRequest`
runs `submitRequestScript` once per request; `CancelRequests` issues a GET and a SET per id. The
SQL producer has `SubmitRequests` and `ReceiveResults(ctx, limit)`. The Rust producer pipelines
up to 1000 script calls or 4 MiB per round trip for submit, and one pipeline of receive-script
calls per receive (`rust/crates/llm-d-async-producer/src/redis_sortedset.rs`).

**Proposal.** Add `SubmitRequests` and `ReceiveResults(limit)` to the Redis producer, pipelined
with per-request outcomes, matching the SQL producer's API.

### SQL transport: notify on result insert

**Problem.** Consumers of the SQL transport must poll `async_results`, which trades result
latency against idle query load.

**Evidence.** No `NOTIFY` or `pg_notify` in any `.go` or `.sql` file. `producer-sql/producer.go`
`pollResults` is a timer loop. The Rust producer polls every `poll_interval`
(`rust/crates/llm-d-async-producer/src/sql.rs`).

**Proposal.** `pg_notify('async_results_<route>', '')` (or one channel with the route as
payload) when the worker inserts results, so a consumer can `LISTEN` and fall back to a slow
poll.

### Cancel by request token

**Problem.** A producer that resubmits a request under a new token cannot cancel only the old
generation. A batch worker that takes over from a crashed owner gives in-flight requests new
tokens; with a token-scoped cancel it could cancel the old generations first and avoid running
them twice.

**Evidence.** Cancel takes ids only. Redis: `CancelRequests(ctx, requestIDs)`
(`producer/redis_sortedset_producer.go`) copies the token in `request-active:<id>`, which the
newest submission overwrites, into the cancel marker. SQL: `Store.Cancel`
(`producer-sql/sqlqueue/store.go`) sets `cancelled = 1` for every generation of the id. The
worker side already checks cancellation per `(id, token)` (`api.CancellationChecker`,
`pkg/redis/sortedset_impl.go`, `CancelledKeys` in `store.go`). The Rust producer mirrors the
id-only cancel (`Producer::cancel` in `rust/crates/llm-d-async-producer/src/producer.rs`), and
the gateway accepts possible duplicate inference after a takeover.

**Proposal.** `CancelRequestTokens(ctx, []struct{ID, Token string})` on both producers, writing
the marker for the given token on Redis and flagging only matching rows on SQL.

### A compatibility test for any producer

**Problem.** Producers not written in Go have no upstream test to prove wire compatibility.

**Evidence.** `test/e2e/e2e_producer_compat_test.go` builds `test/e2e/oldproducer/main.go` from
source against the Go producer v0.10.0 and covers the Redis sorted-set transport only, with no
hook for another producer. The Rust producer carries its own interop tests against the
`ghcr.io/llm-d/llm-d-async:v1.1.0` image on both transports
(`rust/crates/llm-d-async-producer/tests/interop.rs`).

**Proposal.** A compatibility suite that takes a producer command (or image) through an
environment variable, with a small line protocol (submit, cancel, receive, ack), run against
both transports in CI.

### Redis submit script: set the enqueue guard last

**Problem.** `submitRequestScript` sets the enqueue guard before it queues the request. Lua does
not roll back, so a script error after the guard (for example a wrong-typed key) leaves the
guard set and nothing queued. A retry with the same token then reports success. Upstream mints a
fresh token per `SubmitRequest`, so only go-redis's internal retries hit this; a producer that
assigns tokens and retries after a lost reply turns it into a request that is reported queued
and never runs.

**Evidence.** `producer/redis_sortedset_producer.go`: the script runs `SET guard 1 NX PX ttl`
(returning 0 when already set), then `INCR` of the sequence key, `EXPIREAT`, `SET
request-active:<id>`, `ZADD` to the queue and the optional payload `SET`. The guard key is
`enqueueGuardKey` (`request-enqueued:<queue>:<token>`, two minutes). The Rust producer runs a
byte-identical copy (`rust/crates/llm-d-async-producer/src/redis_sortedset/submit_request.lua`)
and asks for a new token after any rejection, but cannot detect a partial failure whose reply
was lost (`rust/crates/batch-gateway-worker/src/dispatch.rs` module docs).

**Proposal.** Check the guard with `EXISTS` at the start and set it with `SET ... PX` as the
last write, after `ZADD` and the payload. The script still runs atomically, so the check and the
set cannot interleave with another submit, and a script that fails part way leaves no guard.

### Install the trace propagator when export is off

**Problem.** A producer that puts W3C trace context in `RequestMessage.metadata`, as the message
docs suggest ("caller-supplied pass-through data (e.g. tracing IDs)"), loses it whenever the
processor runs without an OTLP endpoint: nothing extracts it from `metadata` or injects it into
the inference request. The trace stops at the producer, although the endpoint picker and vLLM
downstream may be exporting.

**Evidence.** `InitTracer` (`internal/otel/otel.go`) returns when `OTEL_EXPORTER_OTLP_ENDPOINT`
is empty, before it installs the `TraceContext` and `Baggage` propagator, which it does only on
the export path. The worker extracts the parent from `metadata` with the global propagator
(`pkg/asyncworker/worker.go`, around the `process-request` span), and the HTTP client injects
through `otelhttp.Transport` (`pkg/server/runner.go`), which uses the same global propagator, so
both are no-ops without it. The Go batch gateway and the endpoint picker install their
propagators unconditionally. The Rust gateway works around it by writing `traceparent` and
`tracestate` into the message `headers` as well as `metadata`
(`rust/crates/batch-gateway-worker/src/dispatch.rs`); with export on, `otelhttp` overwrites that
header with its own span, so the copy matters only with export off.

**Proposal.** Install `propagation.NewCompositeTextMapPropagator(propagation.TraceContext{},
propagation.Baggage{})` before the endpoint check. With the no-op tracer provider, extraction
keeps the remote span context and `otelhttp` re-injects it unchanged, so the trace id reaches
the inference gateway with no spans exported by the processor. Producers can then drop the
header copy.

## praxis

### Per-metric histogram buckets

**Problem.** Histograms recorded by filters other than praxis's body-size histograms render as
summaries, without `_bucket` series, so they cannot be aggregated across pods or graphed with
`histogram_quantile`. A filter cannot fix this: only the code that builds the recorder can set
buckets.

**Evidence.** praxis `crates/protocol/src/http/pingora/metrics.rs`,
`install_prometheus_recorder`: `PrometheusBuilder::new()` with `set_buckets_for_metric` for
`praxis_http_request_body_bytes` and `praxis_http_response_body_bytes` only. `MetricsConfig`
(`crates/core/src/config/metrics.rs`) has no bucket setting. praxis's own
`praxis_http_request_duration_seconds` is a summary too. The batch gateway filters record
`http_request_duration_seconds` with the standalone binary's buckets in mind and get a summary
(`rust/docs/metrics.md`).

**Proposal.** A `metrics.histogram_buckets` map in the configuration (metric name or prefix to
bucket list), applied with `set_buckets_for_metric` where the recorder is installed, plus
default buckets for praxis's own duration histograms.

### A publishable home for `StateOwner`

**Problem.** An external filter crate cannot read the owner the `state_owner` filter resolved.
The owner travels in request extensions keyed by `TypeId`, so the reader must link the same
crate instance as praxis-ai, and that crate is not published.

**Evidence.** praxis-ai `store/src/owner.rs` defines `StateOwner`; `store/Cargo.toml` has
`publish = false`. `apis/src/state_owner.rs` inserts it with `ctx.extensions.insert(owner)`;
the reader helper `require_state_owner` is `pub(crate)`. Extensions are keyed by `TypeId`
(praxis `crates/filter/src/extensions.rs`), so a git dependency on praxis-ai from an external
crate resolves to a different type and `get` returns `None`. The batch gateway filters define
their own owner type and read a trusted tenant header instead
(`rust/crates/batch-gateway-core/src/owner.rs`).

**Proposal.** Move `StateOwner` (and its constructor and validation) into a small crate in the
praxis repository that external filters already depend on, such as `praxis-proxy-filter`, or
publish `praxis-ai-store`.

### `state_owner` removes identity headers before later filters run

**Problem.** A filter after `state_owner` that needs the tenant cannot read the header it came
from, and, without the previous item, cannot read the resolved owner either.

**Evidence.** praxis-ai `apis/src/state_owner.rs`: `queue_header_removal` pushes every ingress
identity header (`ingress_headers()`: the assertion header, or the tenant, issuer and subject
headers) onto `ctx.request_headers_to_remove` during the body pre-read. praxis applies pre-read
mutations before the request phase (`crates/protocol/src/http/pingora/handler/request_filter/pipeline.rs`,
`apply_pre_read_mutations`), so a StreamBuffer filter later in the chain sees the request
without them. The batch gateway documents that its filters cannot be combined with
`state_owner` (`rust/crates/praxis-batch-filters/README.md`).

**Proposal.** Remove the identity headers only from the upstream request, after the filter
chain, or make the removal configurable; together with the previous item, later filters read
the owner instead of the headers.

### A streaming request body that a filter can answer from

**Problem.** A filter that answers a request from its body (an upload endpoint) must buffer the
whole body: the streaming mode delivers chunks only after the request phase, when a terminal
response is no longer possible.

**Evidence.** praxis `crates/filter/src/body/mode.rs`: `BodyMode::Stream`, `StreamBuffer` and
`SizeLimit`. In `crates/protocol/src/http/pingora/handler/request_body_filter.rs` a
`TerminalResponse` or `StreamingTerminalResponse` returned from `on_request_body` is treated as
continue; only `Reject` takes effect. `StreamBuffer` hands the whole body over at once
(`ctx.buffered_request_body`), bounded by `body_limits.max_buffer_bytes` (64 MiB default). The
batch gateway's upload filter buffers files of up to 200 MiB in memory and parses them with
`multer` (`rust/crates/praxis-batch-filters/src/upload.rs`); the standalone server streams them
to the object store.

**Proposal.** A body mode in which the filter receives chunks before an upstream is chosen and
may end the exchange with a terminal or streaming terminal response after the last chunk, with
backpressure on the client.

### The request id on responses praxis produces

**Problem.** A response produced inside praxis (a filter's terminal response, or a rejection
such as the body-size 413) does not carry the request id praxis generated, so clients and logs
cannot correlate it.

**Evidence.** Response filters do run on terminal responses
(`crates/protocol/src/http/pingora/handler/request_filter/terminal_responses.rs`,
`prepare_terminal_response`), but the `request_id` filter echoes only a client-supplied id
(`crates/filter/src/builtins/http/observability/request_id.rs`: a generated id is "deliberately
not echoed"). Rejections go out through `send_rejection_for` (`crates/protocol/src/http/pingora/convert.rs`)
without response filters. The batch gateway filters read the id themselves and set
`x-request-id` on their responses (`rust/crates/praxis-batch-filters/src/filter.rs`,
`response.rs`); praxis's 413 goes out without one.

**Proposal.** An option on `request_id` to echo the generated id on responses produced inside
the proxy, and run response header filters (or at least `request_id`) on rejections.

### Keep `Content-Length` on streaming terminal responses

**Problem.** A filter that streams a body of known length (a file download) cannot send
`Content-Length`: clients lose progress reporting and cannot tell a truncated body from a
complete one.

**Evidence.** `terminal_responses.rs`, `prepare_streaming_headers`, removes `Content-Length`
from every streaming terminal response except HEAD and 304 and sets `Transfer-Encoding:
chunked` on HTTP/1.1. A stream over `body_limits.max_response_bytes` is then cut after the
headers were sent (`streaming_size_limit_exceeded`). The batch gateway sets `Content-Length` on
its `StreamingTerminalResponse` (`rust/crates/praxis-batch-filters/src/response.rs`) and it
is dropped on the wire.

**Proposal.** Keep a filter-provided `Content-Length`, enforce that the stream matches it
(abort the connection on a short or long body), and check it against `max_response_bytes`
before sending the headers so an oversize download gets an error status instead of a truncated
200.
