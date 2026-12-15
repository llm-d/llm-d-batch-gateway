# Deploy the Batch API inside Envoy

## Overview

Use this path to serve the Files and Batch APIs through an Envoy Dynamic Module.
The module embeds the Rust core services in Envoy and sends blocking work to its
background Tokio runtime. The Rust worker and GC stay separate.

This is an experimental integration recipe. Unit tests exercise flow control and
cancellation. The Linux module, S3-backed Files and Batch APIs, authentication,
and SDK compatibility have been exercised on the qualification cluster; see the
[qualification results](../../qualification/results/cluster-2026-12-12.md).
This guide deploys a dedicated Envoy API service; it does not replace an
Istio-managed inference gateway's Envoy image.

## What you get

```mermaid
flowchart LR
  client[Batch client] --> envoy[Envoy + batch_gateway module]
  envoy --> pg[(Same Postgres)]
  envoy --> store[(Same S3 bucket)]
  worker[Rust worker + GC] --> pg
  worker --> store
  worker <--> broker[(Redis)]
  broker <--> async[llm-d-async]
  async --> llmd[Existing llm-d endpoint]
```

The module handles the Files and Batch routes. In this recipe all other routes
return 404. An ordinary Envoy router filter remains last in the chain; add
interactive upstream routes explicitly if this API proxy will also serve them.

## Prerequisites

Complete [the standalone guide's deployment steps](../batch-serving/README.md#deploy),
optionally with its API disabled. Keep `CTX`, `NAMESPACE`, `VALUES`, `MODEL`, `WORK`,
`REV` and `PROXY_TOKEN_FILE` set. Use a registry the cluster can pull from.

The [module SDK](../../../crates/envoy-batch-filters/Cargo.toml) and
[Envoy runtime image](../../../crates/envoy-batch-filters/Dockerfile) are both pinned
to **v1.38.9**. Dynamic Modules use a version-specific ABI: build the module and
runtime together. Do not copy the `.so` into another Envoy version or an arbitrary
Istio proxy image. The build installs Clang/libclang for the SDK's bindings.

## Deploy

### 1. Build the matched module and Envoy image

Run from the repository root, using the cluster's architecture:

```bash
export ENVOY_IMAGE=registry.example.com/your-team/batch-envoy:$REV
docker buildx build --platform linux/amd64 \
  -f rust/crates/envoy-batch-filters/Dockerfile \
  -t "$ENVOY_IMAGE" --push rust
```

The image installs `libenvoy_batch_filters.so` under `/usr/local/lib` and sets
`ENVOY_DYNAMIC_MODULES_SEARCH_PATH`. Its bundled bootstrap is a local-development
example; the next step replaces it with a Kubernetes configuration using the
shared Postgres, S3 and sealing settings.

### 2. Keep worker and GC; replace the API

Switching from a running standalone API causes a brief API interruption. It does
not stop batch processing.

```bash
helm upgrade --install batch-gateway rust/deploy/chart/batch-gateway \
  --kube-context "$CTX" -n "$NAMESPACE" -f "$VALUES" \
  --set deployments.api.enabled=false --wait --timeout 10m
helm get values batch-gateway --kube-context "$CTX" -n "$NAMESPACE" \
  --all --output json > "$WORK/installed-values.json"
python3 rust/deploy/guides/render-embedded.py envoy \
  --values "$WORK/installed-values.json" --image "$ENVOY_IMAGE" \
  --namespace "$NAMESPACE" > "$WORK/envoy.json"
kubectl --context "$CTX" -n "$NAMESPACE" apply --dry-run=server -f "$WORK/envoy.json"
kubectl --context "$CTX" -n "$NAMESPACE" apply -f "$WORK/envoy.json"
kubectl --context "$CTX" -n "$NAMESPACE" rollout status deployment/batch-envoy --timeout=5m
```

The generated bootstrap uses `envoy.filters.http.dynamic_modules` with module name
`envoy_batch_filters` and filter name `batch_gateway`. Its `filter_config` is a
`google.protobuf.StringValue` carrying JSON accepted by the Rust configuration
parser. It mounts the same credential files, proxy token and sealing keyring as
the backend. The worker's migrations must succeed first; the module runs no DDL.

Uploads stream through a one-chunk channel, leaving excess bytes in Envoy's
watermarked buffer. Downloads pause while downstream writes are above their high
watermark. Each queued chunk is at most 64 KiB; the download task also retains the
current source chunk. The Envoy buffer limit is 128 KiB. Stream completion or
destruction cancels its task, and a storage failure after headers resets the
stream. These are per-request controls, not a process-wide memory limit.

The generated HTTP connection manager has a 600-second stream-idle timeout.
Coordinate it with `files.upload_timeout`, intermediary timeouts and slow-client
requirements when changing file sizes.

## Verify

Stop any existing port-forward on 18000. In a second terminal:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" port-forward service/batch-envoy 18000:8000
```

In the original terminal:

```bash
export BASE_URL=http://127.0.0.1:18000
bash rust/deploy/guides/smoke.sh
kubectl --context "$CTX" -n "$NAMESPACE" logs deployment/batch-envoy --tail=100
```

A successful smoke test proves that requests go through the embedded API, shared
storage, worker, transport and inference endpoint. The pod's TCP readiness probe
only proves that the listener opened; the authenticated API request in the smoke
test is required to check lazy database/service initialization.

The admin listener is bound to loopback and has no Kubernetes Service:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" port-forward deployment/batch-envoy 19901:9901
# In another terminal:
curl --fail http://127.0.0.1:19901/ready
curl --fail http://127.0.0.1:19901/stats/prometheus
```

Before increasing traffic, exercise slow uploads, slow downloads, client
cancellation, worker takeover and rolling updates on the real cluster. Observe
pod memory and active requests while a client is stalled, and verify that an
interrupted download is not reported as a complete output file. These checks
extend the functional smoke test; they are not asserted by the TCP probe.

## Cleanup

Stop port-forwards and remove the embedded resources:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" delete -f "$WORK/envoy.json"
```

Return to the standalone API without deleting the backend:

```bash
helm upgrade --install batch-gateway rust/deploy/chart/batch-gateway \
  --kube-context "$CTX" -n "$NAMESPACE" -f "$VALUES" \
  --set deployments.api.enabled=true --wait --timeout 10m
```

For full removal, follow the [backend cleanup](../batch-serving/README.md#cleanup).
Remove any Praxis resources before deleting the shared namespace.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Envoy cannot load the module | SDK/runtime version match, image architecture, `.so` location and search path |
| Envoy rejects the bootstrap | Dynamic Module extension exists in this runtime; use the generated bootstrap and exact type URLs |
| API returns 503 | Worker migration logs; identical Postgres, table and storage settings; mounted credential files |
| API returns 401 | Both trusted headers and the shared token; do not use `default_tenant` to bypass authentication |
| Unmatched routes return 404 | Expected for this dedicated API; configure upstream routes separately if needed |
| Download resets | Inspect object-store errors and timeouts; retry the file request instead of treating partial bytes as complete |

## Upgrades

Upgrade the backend with the same source revision, apply compatible migrations,
then rebuild the module and matched Envoy runtime together. Re-export Helm values
and re-render the resources after configuration changes. Restart the Deployment
after replacing Secret contents under the same name. Keep the admin port private.
For incompatible schema changes, follow the
[schema upgrade procedure](../../../docs/operations.md#schema-migrations).
