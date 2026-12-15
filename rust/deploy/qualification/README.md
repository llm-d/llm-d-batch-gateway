# Real-cluster qualification

This harness runs the standalone Rust gateway against a real two-GPU vLLM
model. It reuses the [E2E manifests](../README.md), adding persistent volumes
for PostgreSQL, SeaweedFS, and Valkey, with Valkey AOF and `appendfsync always`.
The [deployment guides](../guides/README.md) describe the serving topologies.
See the [cluster acceptance run](results/cluster-2026-12-12.md) and
[verified SIGKILL run](results/cluster-recovery-2026-12-13.md) for results and limits.

Published evidence uses the neutral context label `qualification-cluster`; replace that
placeholder with your own kubeconfig context when running the commands below.

Requirements: `kubectl`, `helm`, `uv`, access to a cluster with two available
GPUs on one node, a storage class, and credentials to pull the gateway image.
Crash drills also require permission to patch Deployments and Pod ephemeral
containers. A temporary helper runs as root with only `CAP_KILL` inside each
target Pod's shared process namespace; it has no host access or mounted secrets.
The helper uses a digest-pinned PostgreSQL image for its process utilities.
All cluster commands require an explicit context and namespace. Use a new,
dedicated namespace: the harness refuses to modify an existing namespace
without its ownership label. Do not run tests concurrently in that namespace.

Run these commands from `rust/deploy/qualification`. Build an image using
`../e2e/run.sh build`, then deploy its returned digest:

```bash
uv run run.py deploy --context qualification-cluster \
  --namespace wseaton-batch-qual --transport redis \
  --storage-class shared-vast \
  --pull-secret-from weaton-dev/quay-wseaton-pull \
  --image quay.io/wseaton/batch-gateway-rs@sha256:REPLACE_WITH_BUILD_DIGEST

bash ../e2e/run.sh test --context qualification-cluster \
  --namespace wseaton-batch-qual --local-port 18000 \
  --report /tmp/redis-acceptance.json

uv run run.py test --context qualification-cluster \
  --namespace wseaton-batch-qual --transport redis \
  --report /tmp/redis-qualification.json
```

The acceptance suite covers bulk completion, rejected requests, invalid input,
cancellation, and SDK compatibility. Qualification checks that missing and
incorrect proxy tokens are rejected, adds a file upload and
byte-for-byte download exceeding 32 MiB, then separate worker, dispatcher,
PostgreSQL, Valkey, and SeaweedFS crash drills. Each drill waits for partial batch
completion before sending SIGKILL to the target containers' main processes.
The harness verifies exit code 137 for each original container ID and lets
Kubernetes restart it in place. Zero-grace deletion alone can permit a clean
shutdown and does not count as evidence of an abrupt process crash.
The SQL dispatcher drill additionally requires claimed requests in the queue.
Every recovered batch must finish with all expected IDs exactly once, in
input order, successful responses, and matching counts. These checks establish
exactly-once *output*, not exactly-once inference execution.
Each target must become ready with a new container ID. Reports distinguish the
time from fault injection to verified output (`recovery_seconds`) from total
drill time; neither is a latency benchmark.
The harness temporarily enables `shareProcessNamespace` on each target so the
application is not PID 1 (Linux restricts signals to namespace-init processes).
Helpers are prepared before submitting work, and the original namespace-sharing
settings are restored when the run ends. This instrumentation is confined to
the qualification namespace and does not enable application failpoints.
The harness does not force-delete storage Pods: deletion can overlap a restarted
database process and its replacement on the same persistent volume.

Repeat deploy, acceptance, and qualification with `--transport sql` after all
Redis batches have finished. Do not switch transports with active work.
The existing PVCs and credentials are retained. `--scenario NAME` restricts a
qualification rerun to an individual case; `--lines` and `--timeout` adjust
batch size and the recovery deadline. A missed fault window fails the test.
JSON reports include the source checkout commit, container image IDs, fault
timing, observed counts, and outcomes. The image digest identifies the tested
binary; the checkout commit alone does not.

Release the GPUs after testing:

```bash
uv run run.py release-gpus --context qualification-cluster \
  --namespace wseaton-batch-qual
```

This retains the namespace and data for inspection. Delete the dedicated
namespace when finished with the evidence; storage classes with a `Retain`
policy also require explicit PV/backend-volume cleanup.

## Embedded API checks

Build the images using the [Praxis](../guides/praxis/README.md) and
[Envoy](../guides/envoy/README.md) guides. The qualification deployment installs
the normal Helm release, so the guides' `helm get values --all --output json`
and embedded renderer commands work against this namespace. Both embedded APIs
can coexist with the standalone API for comparison. Use digest-pinned images
and the same source revision as the backend.

Point the acceptance runner at the embedded Service:

```bash
bash ../e2e/run.sh test --context qualification-cluster \
  --namespace wseaton-batch-qual --api-service batch-envoy \
  --report /tmp/envoy-acceptance.json

uv run run.py test --context qualification-cluster \
  --namespace wseaton-batch-qual --transport sql --api-service batch-envoy \
  --scenario large-upload --report /tmp/envoy-upload.json
```

Substitute `batch-praxis` for Praxis. Use the transport actually deployed in
the namespace. Omitting `--scenario` also runs the backend crash drills through
that API. The upload scenario alone does not establish streaming memory bounds
or slow-client behavior.

These are container crash/recovery tests inside real Pods on healthy nodes.
They do not simulate a partitioned owner that remains alive. This suite does not
qualify node partitions, mixed binary versions, or Go-to-Rust migrations.

## Progress metrics and alerts

After deploying the current image and waiting for vLLM readiness, run from the
repository root:

```bash
uv run rust/deploy/monitoring/qualify.py --context qualification-cluster \
  --namespace wseaton-batch-qual --report /tmp/progress-alerts.json
```

This temporarily scales workers, object storage and GC; it also holds a bounded
PostgreSQL table lock that blocks GC writes while allowing progress reads. The
namespace must have the qualification ownership label and must not be shared
with another test. It creates an isolated, ephemeral Prometheus with namespace
Pod-read RBAC and no Alertmanager, using the actual Helm-rendered rules with short
qualification thresholds. No PrometheusRule is installed into shared monitoring.
The report records pending/firing/resolved transitions for all six alerts,
image digests and 64 ordered successful outputs after worker recovery. Replicas
are restored and the temporary monitor is removed even on failure. Inspect a
failed run for unfinished test batches before rerunning. Release the model GPUs
using the command above when finished.

Production thresholds and recovery procedures are in the
[recovery runbooks](../../docs/runbooks/recovery.md). The deterministic Prometheus
suite tests default thresholds, freshness gating and replica deduplication:
`uv run rust/deploy/monitoring/test-rules.py --docker`.
