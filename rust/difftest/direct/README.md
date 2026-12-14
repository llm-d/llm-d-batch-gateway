# Direct-dispatch differential suite

This suite runs the production Go API/processor and Rust API/worker against real
PostgreSQL, filesystem stores and a scripted HTTP server. It uploads input files,
creates batches, downloads terminal output/error files and compares the two
implementations. No Redis, llm-d-async, EPP or GPU is involved.

The Go reference launcher calls the production API server, clientset, processor,
HTTP client and AIMD implementation. Its only adaptation is supplying a database
URL directly, avoiding a machine-global `/etc/.secrets` mount. It uses the same
hostname ownership identity as the production processor. There is no copied Go
routing, dispatch, retry, checkpoint or recovery implementation in the harness.

## Run

From the repository root, with Go, the repository Rust toolchain, OpenSSL, uv and
a **disposable** PostgreSQL instance whose test user can create databases:

```sh
mkdir -p rust/target/difftest/direct
go build -o rust/target/difftest/direct/go-reference ./rust/difftest/direct/go-reference
cargo build --manifest-path rust/Cargo.toml --locked -p batch-gateway

uv run --locked rust/difftest/direct/run.py --self-test

export TEST_POSTGRES_URL='postgres://postgres:postgres@127.0.0.1:5432/postgres?sslmode=disable'
uv run --locked rust/difftest/direct/run.py \
  --go-bin rust/target/difftest/direct/go-reference \
  --rust-bin rust/target/debug/batch-gateway \
  --output rust/target/difftest/direct/run-$(date +%s)
```

`--postgres URL` overrides the environment. `--case NAME` selects a case and can
be repeated; unknown names fail. A full run also executes the negative control. `--self-test` runs the comparator
and keep-alive teardown regression tests without PostgreSQL or gateway binaries.
The output directory must be new. Each side gets a uniquely named database and
store; the harness terminates and joins its child processes and drops those
databases on exit. It retains configs, logs, raw observations and the report.
PostgreSQL itself belongs to the caller. Temporary TLS keys and the bearer token
are generated test credentials only; do not supply production secrets.

The [CI workflow](../../../.github/workflows/ci-rust-failpoints.yml) runs this suite
in its own PostgreSQL-only job and uploads `report.json` and process logs even on
failure. Python dependencies are pinned in `run.py.lock`.

## Coverage

| Area | Cases / assertions |
| --- | --- |
| HTTP status | 200, 201, 204, 400, 401, 403, 404, 408, 409, 422, 429, 500, 501, 502, 503, 504, 599; final counts, file placement, exact response status/body and request ID |
| Response parsing | Empty, null, array, scalar and malformed bodies under 200/400/503; gzip; decompressed response byte limit |
| Retries | Success after 429/500/502/503/504; exhaustion; disabled retries; capacity retry followed by permanent error; connection loss; truncated response; timeout then success and exhaustion |
| Backoff | Actual attempt timestamps within status-dependent exponential/jitter bounds; Retry-After zero, positive clamping, invalid value, past and future HTTP dates on both 429 and 503 |
| TTL shedding | 429/503 do not retry `rejected-ttl-expired`; 500 retains the Go retry rule; line errors and terminal-state differences are pinned |
| Routing | Explicit models, unknown model, default destination, shared aliases and distinct destinations; base path and batch endpoint preserved; chat/completions, completions and embeddings |
| Headers | Configured bearer token overrides forwarded Authorization; forwarding without configured token; allowlisted header preserved; other headers excluded; request body unchanged |
| Concurrency | Global cap within a batch spanning destinations, shared endpoint cap across models/batches, batch-local global caps, fixed-limit mode; peak occupancy is asserted, not merely compared |
| AIMD | Final capacity errors and successful capacity retries; signal labels; network/read/parse errors; full success windows; multiplicative floor; additive steps; minimum and maximum clamps |
| Lifecycle | Cancel and deadline during HTTP and permit waits; cancel/deadline during retry sleep; SIGKILL before response; SIGKILL after a first result checkpoint; graceful stop/restart |
| Recovery | Final output contains each input once; already checkpointed inference is not repeated; both production workers resume their own durable state |
| TLS | Private CA, mutual TLS with client certificate verification, refusal of an untrusted certificate, explicit verification bypass |
| Configuration | Both reject zero limits, endpoint limit above global, invalid AIMD floor/factor/increment, negative retry count |
| Usage | Compare Go/Rust token metric totals and preserve response usage; independently assert Rust durable batch usage equals completed output usage |
| Oracle | Change only the Rust backend response in an extra live case and require the comparator to reject that exact response-body difference |

The corpus has 91 named cases plus the live negative control. The two AIMD cases
each drive 25 sequential batches to exercise the controller's state transitions.
Concurrency cases use overlapping batches and multiple lines. The run fails at
the first unexpected difference so unfinished work cannot contaminate later cases.

## What is compared and normalized

Each ordinary case compares terminal status, all request counts, output/error
placement, custom IDs, response statuses and bodies, error codes/messages, HTTP
attempt count/order, backend request paths and JSON bodies, selected headers,
AIMD limit/increase/decrease counts and signal labels, and prompt/completion token
metrics. Responses must refer to a submitted request ID, never the upstream's
replacement ID. Concurrent cases compare by custom ID and assert occupancy;
completion order is not part of the contract.

Generated output IDs are removed only after request-ID relationships are checked.
JSON formatting/key order is ignored. Parse/network diagnostics differ by client
library and Rust intentionally sanitizes them: nonempty messages under exactly
`PARSE_ERROR` and `SERVER_ERROR` become a diagnostic marker; raw messages remain
in the report. Timing uses bounded assertions because independent random jitter
and operating-system scheduling cannot be byte-identical. Endpoint metric label
values differ (Go client label versus Rust alias), so the suite compares the
single pooled controller's values and signal names rather than label spelling.

Go does not populate durable batch `usage` in these runs. Rust's additive usage
field is checked against its actual completed output, not discarded as a match.
The existing [API difftest](../README.md) covers file metadata, pagination,
validation and other HTTP-envelope differences; this suite focuses its comparison
on the complete direct inference lifecycle.

## Explicit differences

[`allowlist.json`](allowlist.json) contains exact case/path/left/right values and
reasons. There are no wildcards, and a stale exception fails its case:

- Unknown-model diagnostics retain each implementation's wording.
- Server-side TTL shedding yields a `batch_expired` line on both sides. Go's batch
  completes; Rust's shared finalizer marks a batch containing expired lines expired.
- Rust refuses redirects while Go follows the tested 307.
- Rust enforces the configured decompressed response cap; Go has no such cap.

The latter two cases pin the resulting call, status, count and token differences.
No new mismatch should be added automatically to this file.

## Complementary recovery tests and limits

The Rust worker's `tests/direct.rs` runs deterministic failpoints at the response
and checkpoint boundaries, including transient PostgreSQL checkpoint failure. It
proves persistence retries do not reissue HTTP in the surviving worker and that
committed output/usage is not duplicated. The shared Go/Rust unit vectors remain
useful fast checks. The differential suite adds real process SIGKILL/restart to
those precise in-process crash tests.

This is local protocol and state-machine coverage. It does not qualify Kubernetes
network policies, cloud object stores, real model performance, partitions or node
loss. Keep the Waldorf qualification suite for those deployment properties. Mixed
Go/Rust active ownership and live queued/direct mode switching remain unsupported;
use the documented drained migration/cutover procedures.
