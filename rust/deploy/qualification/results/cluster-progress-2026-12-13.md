# Cluster progress and recovery alert qualification

Run: 2026-12-13 UTC, context `qualification-cluster`, owned namespace
`wseaton-batch-qual`, SQL transport. See the [machine-readable evidence](cluster-progress-2026-12-13.json)
and [recovery runbooks](../../../docs/runbooks/recovery.md).

The gateway image tested was
`quay.io/wseaton/batch-gateway-rs@sha256:29fcdbdd1403203831ae530cc092e324349f579a10be68e40e7beceaa7b6da82`.
It was built from the Rust implementation committed as `2157f4f`, on top of `a08e5a8`.
Migration 0003 applied during the normal Helm upgrade. Application failpoints were
disabled. The report records the checkout as dirty because qualification preceded
the commit containing its results; the image digest identifies the tested binary.

## Method

The harness used an isolated, digest-pinned Prometheus 3.9.1, with namespace-only
Pod-read RBAC, five-second scrapes/evaluations and **no Alertmanager configuration**.
It evaluated rules rendered from the actual chart. No PrometheusRule was persisted
into shared monitoring; the production rule resource passed server-side dry-run
validation against the qualification cluster's Operator CRD.

Only the isolated evaluator used shorter qualification thresholds: unowned/progress/
cleanup age 15s, sweep freshness 75s, snapshot freshness 60s, and 15s hold periods.
Gateway collection remained at its default 30s interval/10s timeout. GC passes used
the existing qualification interval of 30s. These timings exercise the rules and
recovery paths; they are not production SLO measurements.

## Results

All six alert families were observed pending, then firing, then resolved:
`BatchGatewayUnownedBatches`, `BatchGatewayProgressStalled`,
`BatchGatewayDeadlineExceeded`, `BatchGatewayFileCleanupLag`,
`BatchGatewayGCSweepStalled`, and `BatchGatewayProgressUnavailable`.

| Drill | Result | Duration |
| --- | --- | --- |
| worker outage, stalled progress, deadline and ordered recovery | Passed | 61.7s |
| object-store outage and durable cleanup recovery | Passed | 360.5s |
| blocked GC sweep with independently fresh snapshots | Passed | 119.0s |
| missing collector and restart recovery | Passed | 30.9s |

The worker outage used two API-created batches: one normal batch and one with a
10-second completion window. Restoring workers produced 64 successful outputs,
with every expected custom ID exactly once and in input order, matching batch
counts. The short-window batch became expired. No catalog rows were edited to
manufacture progress or deadline violations.

The file alert remained active across successful GC passes during the default
300-second cleanup retry lease. One captured snapshot showed cleanup age 317s
while both collection and sweep timestamps were fresh. Restoring storage and
waiting for normal retry purged the candidate and resolved the alert.

A bounded SHARE table lock blocked GC writes while allowing snapshot reads. The
files-sweep alert fired with fresh collection timestamps, then cleared after the
lock was released. Scaling GC to zero fired the unavailable alert; a new GC Pod
collected fresh state and resolved it.

The temporary Prometheus, ConfigMap, ServiceAccount and RBAC objects were removed.
Final deployment counts are API 2, worker 2, GC 1; PostgreSQL, Valkey, SeaweedFS and
llm-d-async remain healthy. vLLM was scaled to zero and its Pod removed, releasing
two GPUs. No nonterminal batches, pending cleanup rows or waiting database locks
remained at the final check. The gateway database passed `pg_amcheck` after its
`amcheck` extension was installed for this integrity check.

## Local validation

- 409 library tests passed across the Rust workspace with all features.
- 102 PostgreSQL integration tests passed: legacy adoption, migration concurrency,
  batch/file/worker catalogs and the new progress tests.
- Strict Clippy passed for all targets/features; Rust formatting passed.
- All 121 Helm tests passed and the chart passed lint.
- Promtool validated all six rendered alerts and passed 22 scenarios covering
  firing, holds, resolution, missing/stale snapshots, replica deduplication and
  namespace isolation.
- Python lint and changed-file pre-commit checks passed. Repository-wide
  `make pre-commit` still hits existing generic-YAML parser failures on Helm and
  multi-document files and missing PyYAML for unrelated benchmark tests. Go hooks
  were skipped for these Rust-only changes. Rendered Helm and changed YAML/JSON
  were checked separately.

## Scope

These drills validate aggregate durable progress, actual alert evaluation and
recovery in the qualification deployment. Default alert thresholds were tested
with promtool; short thresholds were used for live fault drills. They do not
establish production throughput, long-duration stability, multi-region behavior,
Alertmanager notification delivery or exactly-once inference execution. The
previous [SIGKILL qualification](cluster-recovery-2026-12-13.md) covers abrupt process
restarts; this suite uses replica outages and a bounded database lock.
