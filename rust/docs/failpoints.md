# Recovery failpoints

The `failpoints` Cargo feature enables six named async gates. It is off by
default. Normal builds contain neither the gates nor their call sites. There
is no environment variable, HTTP endpoint, or production configuration toggle.

Each service or worker receives its own `Failpoints` value. Clones share its
one-shot gates; independently constructed values remain isolated, including
when tests run concurrently. A paused operation yields its executor thread.

| Name | Durable state when reached | Recovery invariant |
|---|---|---|
| `files/after-publish` | Object bytes exist; catalog row is pending | File stays invisible; abandoned-upload GC removes bytes and releases quota |
| `worker/after-submit` | Transport accepted requests; ledger still says assigned | Retry/takeover preserves work and produces one output per input, including when stale results arrive |
| `worker/after-checkpoint` | Result rows and spills are committed; deliveries are unacknowledged | Redelivery preserves spill objects and does not increment counts twice |
| `worker/direct-after-response` | HTTP response is retained in memory; ledger still says assigned | Retry persistence without repeating HTTP; a crash may repeat inference but never output or usage |
| `worker/direct-after-checkpoint` | Direct result and usage are committed | Restart does not call inference again |
| `worker/after-claim` | Worker holds a durable ownership epoch; processing has not started | A resumed expired owner cannot advance/dispatch the batch, release the new owner's lease, or finalize it |

The inline comments at each call site describe why its exact placement matters.
Result collectors are token-fenced independently of batch ownership epochs.
Ingest inserts may repeat before a stale owner observes lease loss; they are
idempotent by batch and ordinal and cannot advance the batch's status.

## Controlling a test

```rust,ignore
let mut points = Failpoints::default();
let mut gate = points.pause("worker/after-submit");
let worker = Worker::start(&config, deps).await?.with_failpoints(points);
// Spawn worker.run(...), then submit a batch.
tokio::time::timeout(Duration::from_secs(10), gate.reached()).await??;
// Inspect durable state while the operation is paused, then choose one:
gate.resume(); // continue normally
// gate.fail(); // return an injected error at this boundary
// Or abort and join the operation's task before dropping gate.
```

`DefaultFileService::with_failpoints` attaches file-upload gates. Arm gates
before starting work. Only the first hit pauses; later hits pass through.
Dropping the controller resumes its waiter, including during test unwinding.
Bound every rendezvous with a timeout, and release controllers before asking a
paused worker to shut down gracefully.

The recovery suite aborts and joins the existing worker/upload task at the gate
to skip graceful release and cleanup, then starts a fresh instance over the same
database and store. This is deterministic application crash simulation; it does
not replace process SIGKILL, storage durability or node-partition testing on a
real cluster. Injecting an error exercises ordinary error cleanup instead.

The [cluster qualification harness](../deploy/qualification/README.md) supplies
the process-crash complement: it SIGKILLs active workloads, verifies exit code
137 for their original container IDs, then verifies Kubernetes restarted them.
It samples active batch progress rather than pausing at these exact gates.

## Running the tests

From `rust/`, with Docker available:

```sh
cargo test -p batch-gateway-core --features failpoints --lib failpoints
cargo test -p batch-gateway-worker -p batch-gateway-postgres \
  --features failpoints --test faults --test file_service failpoint_
cargo test -p batch-gateway-worker --features failpoints --test direct
```

To use disposable external servers, set `BATCH_GATEWAY_TEST_POSTGRES_PORT` and
`BATCH_GATEWAY_TEST_REDIS_PORT`. Both must be reachable on `127.0.0.1`;
PostgreSQL uses `postgres:postgres` and Redis uses no authentication. Each test
creates an isolated database, and queue names are unique. The caller owns server
cleanup. Direct tests require only PostgreSQL. Never point these settings at shared or production services.

The [CI workflow](../../.github/workflows/ci-rust-failpoints.yml) starts disposable
PostgreSQL and Redis services, checks normal builds and feature-enabled code,
then runs gate lifecycle tests and queued and direct recovery cases. The existing lost
checkpoint-reply regressions remain separate: a known committed-but-unacked
result and an unknown commit outcome are different failure boundaries.
