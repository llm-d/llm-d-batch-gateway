# Deploy the Batch API inside Praxis

## Overview

Use this path to serve the Files and Batch APIs from a Praxis process while the
Rust worker and garbage collector continue running separately. Both filters call
the same core services as the standalone API.

This is an experimental integration recipe. Its Linux image, S3-backed Files and
Batch APIs, authentication, and SDK compatibility have been exercised on the qualification cluster;
see the [qualification results](../../qualification/results/cluster-2026-12-12.md).
It does not configure the llm-d inference gateway itself.

## What you get

```mermaid
flowchart LR
  client[Batch client] --> praxis[Praxis: Files and Batches filters]
  praxis --> pg[(Same Postgres)]
  praxis --> store[(Same S3 bucket)]
  worker[Rust worker + GC] --> pg
  worker --> store
  worker <--> broker[(Redis)]
  broker <--> async[llm-d-async]
  async --> llmd[Existing llm-d endpoint]
```

Only the API process changes. Praxis does not claim batches, dispatch inference,
finalize outputs or perform garbage collection. Those responsibilities remain
with the chart's worker and GC deployments.

## Prerequisites

Complete [the standalone guide's deployment steps](../batch-serving/README.md#deploy),
optionally with its API disabled. Keep `CTX`, `NAMESPACE`, `VALUES`, `MODEL`, `WORK`,
`REV` and `PROXY_TOKEN_FILE` set. The same registry must be usable for the Praxis
image, including `imagePullSecrets` when needed.

The checked-in [Containerfile](Containerfile) builds praxis-ai with this crate,
using the revisions selected by the existing
[integration build helper](../../../crates/praxis-batch-filters/tests/praxis-ai.sh).
A stock praxis-ai image does not include these filters. The helper pins Praxis
itself to the revision in `rust/Cargo.toml`, avoiding two incompatible filter
registries. Build requires access to GitHub and the Cargo registry.

## Deploy

### 1. Build an image containing the filters

Run from the repository root. Choose your cluster's platform:

```bash
export PRAXIS_IMAGE=registry.example.com/your-team/batch-praxis:$REV
docker buildx build --platform linux/amd64 \
  -f rust/deploy/guides/praxis/Containerfile \
  -t "$PRAXIS_IMAGE" --push .
```

The helper's development profile is compiled with optimization level 3 and no
debug info. Use the same checkout for the gateway and embedded images so they
agree on schema compatibility and configuration.

### 2. Keep worker and GC; disable the standalone API

This causes a brief API interruption when switching an existing installation.
Batch processing continues.

```bash
helm upgrade --install batch-gateway rust/deploy/chart/batch-gateway \
  --kube-context "$CTX" -n "$NAMESPACE" -f "$VALUES" \
  --set deployments.api.enabled=false --wait --timeout 10m
helm get values batch-gateway --kube-context "$CTX" -n "$NAMESPACE" \
  --all --output json > "$WORK/installed-values.json"
python3 rust/deploy/guides/render-embedded.py praxis \
  --values "$WORK/installed-values.json" --image "$PRAXIS_IMAGE" \
  --namespace "$NAMESPACE" > "$WORK/praxis.json"
kubectl --context "$CTX" -n "$NAMESPACE" apply --dry-run=server -f "$WORK/praxis.json"
kubectl --context "$CTX" -n "$NAMESPACE" apply -f "$WORK/praxis.json"
kubectl --context "$CTX" -n "$NAMESPACE" rollout status deployment/batch-praxis --timeout=5m
```

The renderer copies the installed chart's shared service settings into both
filters. It mounts the same database/S3 credentials, proxy token and sealing keys.
It deliberately omits worker and GC settings from the API filter configuration.
The chart's initContainers have already migrated the shared database; the filters
do no DDL and start services lazily on the first API request.

The generated filter chain has `request_id`, `trace_context`, then
`batch_gateway_files` and `batch_gateway_batches` with route conditions. These are
top-level filters; branch chains do not provide their buffered bodies. Do not put
the praxis-ai `state_owner` filter ahead of them: it removes the tenant headers
these filters need. Unmatched routes return 404 in this dedicated API deployment.

Praxis buffers a whole upload before parsing it. The generated request and buffer
limits equal `files.max_file_bytes + files.max_form_overhead_bytes` from the shared
configuration (16 MiB plus framing in the sample). Concurrent uploads multiply
that memory cost. Downloads have an explicit 1 GiB response ceiling in this
recipe; adjust it if your output files can be larger. The
[adapter reference](../../../crates/praxis-batch-filters/README.md#differences-from-the-standalone-server)
describes the response and metric differences.

## Verify

Stop any existing port-forward on 18000, then run this in a second terminal:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" port-forward service/batch-praxis 18000:8000
```

In the original terminal:

```bash
export BASE_URL=http://127.0.0.1:18000
bash rust/deploy/guides/smoke.sh
kubectl --context "$CTX" -n "$NAMESPACE" logs deployment/batch-praxis --tail=100
```

The same two-line batch must complete through Praxis and the unchanged worker.
Pod readiness here checks the TCP listener only; an authenticated `/v1/files`
request at the start of the smoke test checks that lazy service startup succeeds.
An admin health response alone does not prove the database or schema is usable.

Inspect the local-only admin listener through a separate port-forward:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" port-forward deployment/batch-praxis 19901:9901
# In another terminal:
curl --fail http://127.0.0.1:19901/metrics
```

Check response IDs and tenant rejection as well: valid requests should carry
`x-request-id`; a request without the proxy token must return 401. Keep the admin
listener private when adding ingress or interactive inference routes.

## Cleanup

Stop port-forwards, then remove only the embedded API resources:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" delete -f "$WORK/praxis.json"
```

To return to the standalone API with the backend intact:

```bash
helm upgrade --install batch-gateway rust/deploy/chart/batch-gateway \
  --kube-context "$CTX" -n "$NAMESPACE" -f "$VALUES" \
  --set deployments.api.enabled=true --wait --timeout 10m
```

For full removal, follow the [backend cleanup](../batch-serving/README.md#cleanup).
Remove any Envoy resources from the sibling guide before deleting the namespace.
The embedded API does not own the external database or bucket.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Unknown filter at startup | Use the custom image, not the stock Praxis image; verify the build helper registered both filters |
| Filter registry type mismatch while building | Both praxis-ai and this crate must resolve Praxis from the same pinned Git revision |
| 503 after pod becomes ready | Worker migration logs, shared database/table names, S3 credentials; service startup retries after five seconds |
| Large upload returns 413 | Praxis's request/buffer limits must cover the file limit plus multipart overhead |
| Download ends early | The recipe's `body_limits.max_response_bytes` must cover that output file |
| Missing tenant or trace information | Preserve trusted headers; use the generated top-level filter order |

## Tuning and upgrades

Update the gateway and Praxis images from the same revision. Upgrade the backend
first so compatible migrations are applied, then re-export Helm values, re-render
and apply the embedded resources. Restart the Deployment after changing Secret
contents under the same name. For incompatible migrations, stop serving and
follow the [schema upgrade procedure](../../../docs/operations.md#schema-migrations).

For policy-authenticated tenants and durable token budgets, continue with the
[Praxis batch quota guide](../praxis-quota/README.md).
