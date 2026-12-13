# batch-gateway (Rust)

OpenAI-compatible Batch and Files APIs for llm-d. Upload a JSONL file, create a batch, download
the results.

```mermaid
flowchart LR
    client([OpenAI SDK]) --> api

    subgraph gw [batch-gateway]
        api[api]
        worker[worker]
        gc[gc]
    end

    api --> pg[(Postgres)]
    api --> store[(S3 / GCS / files)]
    worker --> pg
    worker --> store
    gc --> pg
    gc --> store

    worker -- requests --> async[llm-d-async]
    async -- results --> worker
    async --> epp[endpoint picker] --> model[model servers]
```

- **One binary, three roles.** `api`, `worker` and `gc` run together or as separate deployments.
- **Async only.** Every line goes through llm-d-async (Redis or Postgres transport). The gateway
  never calls a model server.
- **One coordination store.** Postgres holds metadata, leases and the per-line ledger. The object
  store holds bytes.
- **Embeddable.** The same HTTP API runs inside praxis-ai as two filters.

## How a batch runs

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant A as api
    participant P as Postgres
    participant W as worker
    participant L as llm-d-async
    participant M as Model server

    C->>A: POST /v1/files
    C->>A: POST /v1/batches
    A->>P: insert batch, NOTIFY
    P-->>W: wake
    W->>P: claim lease, write ledger rows
    W->>L: submit lines
    L->>M: inference
    M-->>L: response
    L-->>W: results
    W->>P: record results
    W->>A: output and error files
    C->>A: GET /v1/files/{id}/content
```

```mermaid
stateDiagram-v2
    direction LR
    [*] --> validating
    validating --> in_progress
    validating --> failed
    in_progress --> finalizing
    finalizing --> completed
    in_progress --> cancelling
    cancelling --> cancelled
    in_progress --> expired
    completed --> [*]
```

A worker that dies loses its lease; another worker takes the batch over and resubmits only the
lines without a recorded result.

## Compared with the Go gateway

Same cluster, same Postgres, same object store, a replaying model server.

```mermaid
xychart-beta
    title "Requests per second at concurrency 128 (higher is better)"
    x-axis ["create Go", "create Rust", "upload Go", "upload Rust", "list Go", "list Rust"]
    y-axis "req/s" 0 --> 25000
    bar [12748, 21328, 3950, 5701, 10712, 22970]
```

| | Go | Rust |
|---|---|---|
| Image pull, all roles | 64.7 MiB | 24.7 MiB |
| Cold start to ready | 149 ms | 20 ms |
| Idle API pod | 7.9 MiB | 4.4 MiB |
| Batch, 1,000 lines | 472 lines/s | 825 lines/s |
| Batch, 10,000 lines | 1,022 lines/s | 1,978 lines/s |
| Batch create, c=128 | 12,748 req/s | 21,328 req/s |
| Small upload, c=128 | 3,950 req/s | 5,701 req/s |
| Real model, 200 lines | 13.0 s | 13.0 s |

When inference is the limit the two are equal. See [conclusions](docs/conclusions.md) for what
was not measured.

`compat: go` turns off the features Go does not have, for a like-for-like comparison
([options](docs/operations.md#go-compatibility)).

## Quick start

For deterministic recovery tests, see [failpoints](docs/failpoints.md).

```sh
cargo build --release -p batch-gateway
openssl rand -hex 32 > k1.key && chmod 600 k1.key
cp crates/batch-gateway/config.example.yaml config.yaml

export BATCH_GATEWAY_POSTGRES_URL=postgres://batch:secret@127.0.0.1:5432/batch
export BATCH_GATEWAY_PROXY_TOKEN=change-me

target/release/batch-gateway --config config.yaml migrate
target/release/batch-gateway --config config.yaml --check
target/release/batch-gateway --config config.yaml
```

```sh
curl -H 'X-MaaS-Username: acme' -H 'X-Gateway-Token: change-me' \
  http://127.0.0.1:8000/v1/batches
```

Needs Postgres 13 or newer, a byte store, and an llm-d-async v1.1.0 processor
([setup](docs/operations.md#llm-d-async)).

## Try it against the Go gateway

```sh
just diff-up-rust     # Rust on :18180, Go on :18080, with every dependency
just difftest         # same scenarios against both, diff transcripts and metrics
just difftest-sdk     # OpenAI Python SDK against both
just diff-down
```

## Develop

```sh
just build
just lint
just test
just --list
```

Tests start Postgres, Redis, SeaweedFS and llm-d-async with testcontainers.

## Layout

```mermaid
flowchart BT
    core[batch-gateway-core<br/>API, services, traits]
    pg[batch-gateway-postgres<br/>catalogs, ledger, migrations]
    cfg[batch-gateway-config]
    prod[llm-d-async-producer<br/>Redis and SQL]
    wk[batch-gateway-worker]
    bin[batch-gateway<br/>binary]
    px[praxis-batch-filters]

    pg --> core
    cfg --> core
    cfg --> pg
    wk --> core
    wk --> prod
    bin --> cfg
    bin --> wk
    px --> cfg
```

## Read more

| If you want to | Read |
|---|---|
| Understand the design | [Architecture](docs/architecture.md) |
| Run it | [Operations](docs/operations.md), [config reference](crates/batch-gateway/config.example.yaml) |
| Deploy on Kubernetes | [Standalone, Praxis and Envoy guides](deploy/guides/README.md), [chart reference](deploy/README.md) |
| Know what differs from Go | [Known gaps](docs/known-gaps.md) |
| See the evidence | [Conclusions](docs/conclusions.md), [difftest](difftest/README.md), [bench](difftest/bench/README.md) |
| Map metrics from Go | [Metrics](docs/metrics.md) |
| Embed in praxis | [praxis filters](crates/praxis-batch-filters/README.md) |
| Follow upstream work | [Upstream proposals](docs/upstream-proposals.md) |
