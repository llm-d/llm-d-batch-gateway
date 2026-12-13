# Real-cluster qualification

This harness runs the standalone Rust gateway against a real two-GPU vLLM
model. It reuses the [E2E manifests](../README.md), adding persistent volumes
for PostgreSQL, SeaweedFS, and Valkey, with Valkey AOF and `appendfsync always`.
The [deployment guides](../guides/README.md) describe the serving topologies.
See the [Waldorf run](results/waldorf-2026-12-12.md) for recorded results and limits.

Requirements: `kubectl`, `helm`, `uv`, access to a cluster with two available
GPUs on one node, a storage class, and credentials to pull the gateway image.
All cluster commands require an explicit context and namespace. Use a new,
dedicated namespace: the harness refuses to modify an existing namespace
without its ownership label. Do not run tests concurrently in that namespace.

Run these commands from `rust/deploy/qualification`. Build an image using
`../e2e/run.sh build`, then deploy its returned digest:

```bash
uv run run.py deploy --context coreweave-waldorf \
  --namespace wseaton-batch-qual --transport redis \
  --storage-class shared-vast \
  --pull-secret-from weaton-dev/quay-wseaton-pull \
  --image quay.io/wseaton/batch-gateway-rs@sha256:REPLACE_WITH_BUILD_DIGEST

bash ../e2e/run.sh test --context coreweave-waldorf \
  --namespace wseaton-batch-qual --local-port 18000 \
  --report /tmp/redis-acceptance.json

uv run run.py test --context coreweave-waldorf \
  --namespace wseaton-batch-qual --transport redis \
  --report /tmp/redis-qualification.json
```

The acceptance suite covers bulk completion, rejected requests, invalid input,
cancellation, and SDK compatibility. Qualification checks that missing and
incorrect proxy tokens are rejected, adds a file upload and
byte-for-byte download exceeding 32 MiB, then separate worker, dispatcher,
PostgreSQL, and Valkey crash drills. Each drill waits for partial batch
completion before forcibly replacing the target's Pods with zero grace.
The SQL dispatcher drill additionally requires claimed requests in the queue.
Every recovered batch must finish with all expected IDs exactly once, in
input order, successful responses, and matching counts. These checks establish
exactly-once *output*, not exactly-once inference execution.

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
uv run run.py release-gpus --context coreweave-waldorf \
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
bash ../e2e/run.sh test --context coreweave-waldorf \
  --namespace wseaton-batch-qual --api-service batch-envoy \
  --report /tmp/envoy-acceptance.json

uv run run.py test --context coreweave-waldorf \
  --namespace wseaton-batch-qual --transport sql --api-service batch-envoy \
  --scenario large-upload --report /tmp/envoy-upload.json
```

Substitute `batch-praxis` for Praxis. Use the transport actually deployed in
the namespace. Omitting `--scenario` also runs the backend crash drills through
that API. The upload scenario alone does not establish streaming memory bounds
or slow-client behavior.

These are Pod crash/recovery tests on healthy nodes. Forced API deletion does
not prove that a process on a partitioned node stopped. This suite does not
qualify node partitions, mixed binary versions, or Go-to-Rust migrations.
