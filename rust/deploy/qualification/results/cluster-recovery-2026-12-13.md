# Cluster SIGKILL recovery — 2026-12-13 UTC

All **nine scenarios passed**, covering **11 verified process kills** and
**2,304 successful outputs**. Every 256-line batch completed with each expected
ID exactly once, in input order, and matching total/completed/failed counts.

[Raw reports, container identities and termination evidence](cluster-recovery-2026-12-13.json)
accompany the [repeatable harness](../README.md).

## Tested configuration

- Context `qualification-cluster`, dedicated namespace `wseaton-batch-qual`.
- Standalone gateway source `a22577bec55983aae1625bb0118245f97e0786f4`, normal
  release build with application failpoints disabled.
- Image `quay.io/wseaton/batch-gateway-rs@sha256:5675ff9295482c95e0fcce243d0f6c60b6e845f96ca637836ebba5cb3018a019`.
- Two API replicas, two workers, one GC, and llm-d-async v1.1.0. Inference used
  Qwen2.5-32B-Instruct on two H200 GPUs. Dependency image IDs are in the JSON.
- PostgreSQL, Valkey and SeaweedFS retained their persistent VAST volumes.
  Valkey used AOF with `appendfsync always`. Default leases were retained.

## Recovery results

Times run from fault injection until the output was downloaded and verified.
These are single trials, not latency benchmarks or recovery SLOs. Both workers
were killed in each worker scenario. Other scenarios killed one main process.

| SIGKILL target | Redis transport | SQL transport |
|---|---:|---:|
| Both gateway workers | Passed, 61.1 s | Passed, 60.4 s |
| llm-d-async dispatcher | Passed, 305.9 s | Passed, 43.2 s |
| PostgreSQL | Passed, 304.7 s | Passed, 15.4 s |
| Valkey | Passed, 13.0 s | Not applicable |
| SeaweedFS | Passed, 19.4 s | Passed, 18.6 s |

The SQL dispatcher held **62 claimed requests** immediately before SIGKILL.
The longer Redis cases recovered through the default five-minute leases, without
manual retries or database repairs. Each target had to become ready with a
different container ID. PostgreSQL logs confirmed unclean shutdown, WAL replay,
and successful startup on both transports. Final `pg_amcheck` heap and B-tree
checks passed on both the gateway and async databases.

## Why the harness changed

Zero-grace Pod deletion was insufficient: a preliminary PostgreSQL replacement
logged a clean shutdown. Kubernetes does not wait for process termination when
[force-deleting a Pod](https://kubernetes.io/docs/concepts/workloads/pods/pod-termination/).
The [earlier replacement results](cluster-2026-12-12.md#pod-replacement) remain
useful, but do not establish recovery from SIGKILL.

The harness now prepares a temporary helper in the target Pod's shared process
namespace, sends SIGKILL to its identified main process, and checks exit 137
against the original container ID. It lets Kubernetes restart the container in
place. An intermediate attempt also deleted the Pod after the kill; that could
overlap a restarted database process and its replacement on the same volume,
so that method was discarded. Preliminary runs are excluded from the table.
One interrupted test batch was cancelled through the normal API; database
integrity checks passed before and after the final matrix.

Terminating Pods are excluded during target selection. Helpers are installed
before batch submission, so image pulls do not consume the fault window. The
original process-namespace settings are restored afterward. No product code or
production feature toggle was needed.

## Limits

This proves recovery from main-process death inside real Kubernetes Pods on
healthy nodes, with durable storage surviving. It does not exercise node loss,
network partitions with a live stale owner, storage loss, HA database failover,
mixed-version rollout, or Go-to-Rust migration. It samples partial batch progress;
the four exact boundary rendezvous remain in the [failpoint suite](../../../docs/failpoints.md).

The checks establish exactly-once output, not exactly-once inference execution.
This run used the standalone API; it did not kill the Praxis or Envoy host
processes. It does not establish memory bounds or long-running fairness under
concurrent uploads and mixed workloads.

## Next production work

1. **Progress metrics and tested alerts.** Add pending-work age and progress
   signals, then ship Prometheus rules and runbooks for stalled batches, repeated
   backend failures, GC lag and lease-driven recovery delays. The
   [current metrics](../../../docs/metrics.md#dashboards-and-alerts) include useful
   counters and dashboards, but the Rust chart has no alert rules.
2. **A sustained load qualification.** Run mixed tenants, large uploads, slow
   clients, cancellation and repeated failures over a day. Measure memory,
   database connections, queue age, GC backlog and duplicate inference work.
   Set recovery targets from repeated measurements and the chosen lease settings.
3. **Upgrade, failover and restore drills.** Exercise old/new binaries together,
   compatible migrations and rollback, a live partitioned owner, and the actual
   production database failover path. Restore databases, objects and sealing keys
   together and resume unfinished batches. PostgreSQL's
   [PITR procedure](https://www.postgresql.org/docs/current/continuous-archiving.html)
   requires a tested backup and WAL archive; surviving a process kill is not a
   restore test.
4. **Close the Redis submit ambiguity before relying on that path.** A lost
   reply after a partial Lua-script failure can leave an enqueue guard without
   queued work. The request then waits until batch expiry. The transactional SQL
   path avoids this particular case; see [operational limits](../../../docs/known-gaps.md#operational-limits).
   SQL is the narrower first production target while Redis recovery is hardened.

## Verification and retained state

Python lint, formatting, compilation and changed-file pre-commit checks passed.
Repository-wide pre-commit still encounters the existing Helm/multi-document
YAML parsing failures and missing PyYAML in benchmark tests.

The namespace is back on SQL with all backend deployments ready. There are no
nonterminal batches, ephemeral helpers or temporary shared process namespaces.
vLLM is scaled to zero with no remaining model Pods, releasing both GPUs.
The namespace, test records and PVCs are retained for inspection.
