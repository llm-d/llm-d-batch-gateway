# Progress alerts and recovery

These procedures apply to the Rust gateway's standalone GC and worker roles,
including deployments whose API runs in Praxis or Envoy. The durable catalog is
PostgreSQL; Redis and llm-d-async delivery state alone cannot establish batch
completion. Alert labels identify a release and a status, cleanup reason or sweep.
They deliberately contain no tenant, batch, request or object identifiers.

## Enable and tune

Use an existing Prometheus Operator and configure its namespace, ServiceMonitor
and rule selectors to discover this release:

```yaml
serviceMonitor:
  enabled: true
  labels: {release: prometheus} # Match your Prometheus monitor selector.
prometheusRule:
  enabled: true
  labels: {release: prometheus} # Match your Prometheus rule selector.
  # Override when publishing runbooks at a different location.
  runbookBaseUrl: https://github.com/wseaton/llm-d-batch-gateway/blob/rust-rewrite/rust/docs/runbooks/recovery.md
```

Both objects are opt-in. Prometheus needs to scrape each GC replica, with
`namespace`, `service` and `instance` labels as provided by ServiceMonitor; a
load-balanced scrape of just one Service address is insufficient. Keep at least
one GC role with `observability.progress.enabled: true` (the default). Rule
expressions are scoped to the release's observability Service and namespace.
Alertmanager routing and receivers belong to the cluster operator. This chart
never creates receivers or sends notifications itself.

| Alert suffix | Condition | Hold (`for`) | Values key under `prometheusRule` |
| --- | --- | --- | --- |
| ProgressUnavailable | No snapshot newer than 120s, including absent metrics | 2m | `progressUnavailable` |
| UnownedBatches | A batch has been claimable for more than 120s | 2m | `unownedBatches` |
| ProgressStalled | A batch has made no durable progress for more than 600s | 5m | `progressStalled` |
| DeadlineExceeded | A nonterminal batch is past its deadline | 2m | `deadlineExceeded` |
| FileCleanupLag | File cleanup has been due for more than 900s | 5m | `fileCleanupLag` |
| GCSweepStalled | No GC replica has completed a sweep successfully in 900s | 5m | `gcSweepStalled` |

Each key accepts `for`; all except `deadlineExceeded` accept `seconds`.
`prometheusRule.interval` defaults to `30s`. Threshold crossing starts a pending
alert; continuous violation for the hold duration makes it firing. Resolution
happens on the next evaluation after the condition clears. These defaults are
starting points, not measured production SLOs. Keep snapshot freshness above the
collector interval plus collection, scrape and evaluation delays; keep sweep
freshness above the configured GC pass interval. Set the progress threshold above
legitimate longest inference/finalization pauses and takeover delays; otherwise
large generations or slow object uploads can look stalled. Unowned time starts
when a lease expires, not when the old worker dies. The previous cluster recovery
runs included approximately five-minute dispatcher/PostgreSQL recoveries.

All work alerts exclude stale snapshots **per replica before aggregation**.
ProgressUnavailable fires when no collector is fresh. A failed collection retains
last-good values and increments `batch_gateway_progress_collection_errors_total`;
never interpret those values as current without checking freshness. Collection
success is distinct from batch success. GC sweep success can include deferred
file retries, so the file cleanup age alert remains necessary.

## First checks

Set these explicitly for the affected release; never rely on the current context:

```sh
CTX=qualification-cluster
NS=wseaton-batch-qual
RELEASE=batch-gateway
kubectl --context "$CTX" -n "$NS" get pods -l "app.kubernetes.io/instance=$RELEASE" -o wide
kubectl --context "$CTX" -n "$NS" get events --sort-by=.lastTimestamp
kubectl --context "$CTX" -n "$NS" logs deployment/batch-gateway-gc --since=15m
kubectl --context "$CTX" -n "$NS" logs deployment/batch-gateway-worker --since=15m
```

Substitute Deployment names for combined roles or a different fullname. Check
Prometheus targets and the linked alert expression, then correlate GC failures,
worker claims/lost ownership, requests recorded, storage failures and PostgreSQL
availability. Logs and metrics do not require dumping Secrets, sealed credentials
or customer request bodies. Use authorized tenant-scoped batch APIs for individual
batch inspection.

## Progress unavailable

**BatchGatewayProgressUnavailable** means the state of work is unknown. Check GC
Pod replicas, scrape discovery, `/ready`, recent restarts and migration errors.
If `/metrics` answers but the last snapshot is old, inspect collector timeout/error
logs and PostgreSQL connection saturation or lock waits. Collection runs separately
from the GC sweep, so a blocked sweep should not stop snapshots.

Restore connectivity/capacity or roll out a corrected config. A normal GC rollout
is appropriate for a stuck application process after collecting evidence. Avoid
restarting every replica together. Verify fresh snapshot timestamps, successful
collections and alert resolution before trusting backlog gauges again. If GC
collection was intentionally disabled, disable its progress rules too.

## Unowned batches

**BatchGatewayUnownedBatches** identifies work available for takeover. Check worker
replicas/readiness, capacity limits, database claims and expired leases. Restore
worker capacity or fix the claim error. Allow the configured ownership lease and
poll interval to elapse; a process crash does not immediately make its lease free.
Verify unowned count/age decline and durable request counts advance. A recovered
worker may first need to reconcile an interrupted ingest or finalization.

Do not clear ownership columns or delete Redis entries to accelerate takeover.
Those operations bypass fencing and can create competing owners.

## Progress stalled

**BatchGatewayProgressStalled** tracks the oldest batch in each status. Another
batch making progress cannot hide it. Lease renewal, claim churn and duplicate
counter updates do not reset its clock.

- `validating`: check input reads, input validation and the request ledger.
- `in_progress`: check llm-d-async availability, model routing/readiness, delivery
  retries and result recording. Confirm whether the generation is legitimately
  longer than the configured threshold.
- `finalizing`: check result reads, output uploads and file publication.
- `cancelling`: check worker takeover and cancellation reconciliation.

Restore the failing dependency first. For an unresponsive gateway worker, capture
logs then use a normal rolling restart; durable work resumes after lease recovery.
Verify the affected batch reaches a terminal status, counts agree with its ledger,
and successful output has exactly one line per expected custom ID in input order.
The API being healthy alone does not demonstrate recovery. Never manually mark a
batch completed or remove its ledger to silence an alert.

## Deadline exceeded

**BatchGatewayDeadlineExceeded** means a nonterminal batch remains past its
completion deadline. Check worker expiry reconciliation and PostgreSQL access;
compare the recorded deadline with the database clock. Restore reconciliation and
verify the batch becomes terminal and stops accepting additional work. Do not
extend deadlines by modifying catalog rows. Tenant-requested cancellation is an
API operation with its own reconciliation and should not be used merely to hide
an expiry fault.

## File cleanup lag

**BatchGatewayFileCleanupLag** reports `abandoned` uploads, `expired` ready files or
`deletion` work. Age begins when cleanup becomes due, and survives cleanup claims,
retries and transitions into failed/deletion-pending state. Leased candidates stay
visible; retries cannot make a long-standing object-store failure look new.

Check object-store connectivity, authorization, deletion failures and GC logs.
Restore storage access and let the GC retry. `files.cleanup_lease` (300 seconds by
default) also delays retries after a transient failure. Recovery can therefore
take that lease plus a GC pass after storage is healthy again; do not clear the
lease manually. Verify catalog candidates disappear,
objects are deleted and quota is released; a successful sweep alone is insufficient.
Use the [quota ledger procedure](../operations.md) if independent evidence shows
ledger drift. Do not delete PVCs, storage bindings or quota rows as a recovery step.

For stateful dependencies, preserve the existing volume and use the operator's
normal recovery mechanism. In qualification, abrupt process death was recovered
by kubelet restarting the container in place. **Do not force-delete the storage
Pod after killing its process**: a replacement Pod can overlap an old process on
the same volume. Confirm a single PostgreSQL writer and storage health before
resuming traffic.

## GC sweep stalled

**BatchGatewayGCSweepStalled** names a sweep whose last successful completion is
old. Check `batch_gateway_gc_runs_total{result="error"}` and GC logs, plus database
locks, storage timeouts and pool saturation. Snapshot freshness can remain healthy
while a sweep is blocked. Restore the dependency or roll out a corrected GC config.
For a stuck GC process, collect evidence then restart it normally; do not clear
cleanup leases or retention data manually.

Verify the sweep timestamp advances, relevant cleanup/retention backlog falls and
the alert resolves. Multiple GC replicas are deduplicated using the newest
successful sweep timestamp, since they operate on the same catalog.

## Validate changes

Run `uv run rust/deploy/monitoring/test-rules.py --docker` for tests against the
actual Helm-rendered expressions (or omit `--docker` with `promtool` installed).
The suite covers firing, hold periods, recovery, stale replicas, missing snapshots,
namespace isolation and replica deduplication. Follow the qualification harness
for live tests in an owned namespace. Use an isolated Prometheus with no
Alertmanager receivers for fault injection; do not route synthetic failures into
shared paging. Preserve evidence and restore replicas, dependencies and any
qualification-only thresholds after testing.
