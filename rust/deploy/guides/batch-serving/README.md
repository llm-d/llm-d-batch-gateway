# Batch serving with the Rust gateway

## Overview

Deploy OpenAI-compatible `/v1/files` and `/v1/batches` alongside an existing llm-d
inference stack. Clients upload JSONL, create a batch, poll its status and download
its results. This guide uses Redis transport, S3 storage, and separate API, worker
and garbage-collector deployments. For an inference endpoint without EPP or an
llm-d-async broker, use the [direct HTTP variation](../direct/README.md).

This is an experimental cluster-evaluation recipe. Its configuration is checked
against the repository's chart; a real-cluster run of this recipe is still needed.

## What you get

```mermaid
flowchart LR
  client[Batch client] --> api[Rust API]
  api --> pg[(Postgres)]
  api --> s3[(S3 bucket)]
  worker[Rust worker] --> pg
  worker --> s3
  worker <-->|requests and results| redis[(Redis / Valkey)]
  redis <--> async[llm-d-async]
  async --> router[Existing llm-d gateway] --> models[Model servers]
  gc[Rust GC] --> pg
  gc --> s3
```

Postgres coordinates workers and stores batch metadata. All API, worker and GC
replicas use the same database, tables and object-store identity. In this recipe, the worker sends
every inference request through llm-d-async; the API never invokes a model server.

## Prerequisites

- An existing [llm-d serving deployment](https://github.com/llm-d/llm-d/tree/main/guides/optimized-baseline),
  its gateway URL reachable from this namespace, and its exact served model name.
- A Kubernetes context with namespace-scoped deployment and Secret permissions;
  `kubectl`, Helm 3, Python 3, Bash, `jq`, OpenSSL, curl with `--fail-with-body`, and
  a Linux container builder such as Docker Buildx. No local GPU is required.
- An empty database on Postgres 13 or newer, a pre-created S3 bucket, and standalone
  Redis/Valkey with `maxmemory-policy noeviction`. Redis Cluster and Sentinel are
  not supported by this transport. Use a distinct queue prefix if sharing a broker.
- Credentials with database DDL permissions for the chart's migration initContainers,
  object read/write/list/delete permissions, and broker access. For separate DDL
  and runtime credentials, see [schema migrations](../../README.md#schema-migrations).
- A container registry your builder can push to and the cluster can pull from.
  Set `imagePullSecrets` in the values file if it is private.

Commands run from the repository root in Bash. Choose a new namespace for this
recipe and retain these variables for the embedded guides:

```bash
export CTX=your-cluster-context
export NAMESPACE=batch-guide
export MODEL=your-served-model-name
export IMAGE_REPOSITORY=registry.example.com/your-team/batch-gateway
export REV=$(git rev-parse --short HEAD)
export WORK=$(mktemp -d)
chmod 700 "$WORK"
export VALUES="$WORK/values.yaml"
export PROXY_TOKEN_FILE="$WORK/proxy-token"
kubectl --context "$CTX" create namespace "$NAMESPACE"
```

## Deploy

### 1. Build the gateway image

Build for your cluster's architecture; `linux/amd64` below is an example:

```bash
docker buildx build --platform linux/amd64 \
  -f rust/difftest/Containerfile.rust \
  -t "$IMAGE_REPOSITORY:$REV" --push rust
cp rust/deploy/guides/batch-serving/values.yaml "$VALUES"
cp rust/deploy/guides/batch-serving/llm-d-async.yaml "$WORK/llm-d-async.yaml"
```

Edit `$VALUES`: set `image.repository` and `image.tag` to the image just built,
then set the S3 bucket, region and access-key ID. Add `store.s3.endpoint` for an
S3-compatible service. Keep TLS verification enabled for Postgres; configure
`ssl_root_cert` and a mounted CA if your server uses a private CA.

Edit `$WORK/llm-d-async.yaml`: replace `igw_base_url` with the in-cluster URL of your
llm-d gateway. Keep `batch-guide.requests` and `batch-guide.results` consistent
with the values file. No queue entry should set `result_queue_name`; the gateway
supplies the result route per request. The supplied processor image is the same
v1.1.0 used by the Rust integration stack.

```bash
"${EDITOR:-vi}" "$VALUES" "$WORK/llm-d-async.yaml"
```

### 2. Create credentials and a sealing key

Put the Postgres URL, Redis URL and S3 secret access key in private local files,
with no surrounding quotes. Supply their paths below. The Postgres URL must name
the database provisioned for this installation; the chart does not create it.
Redis URLs may use `rediss://` for TLS.

```bash
export POSTGRES_URL_FILE=/absolute/path/to/postgres-url
export REDIS_URL_FILE=/absolute/path/to/redis-url
export S3_SECRET_FILE=/absolute/path/to/s3-secret-access-key
umask 077
openssl rand -hex 32 > "$PROXY_TOKEN_FILE"
openssl rand -hex 32 > "$WORK/k1.key"

kubectl --context "$CTX" -n "$NAMESPACE" create secret generic batch-postgres \
  --from-file="url=$POSTGRES_URL_FILE"
kubectl --context "$CTX" -n "$NAMESPACE" create secret generic batch-redis \
  --from-file="url=$REDIS_URL_FILE"
kubectl --context "$CTX" -n "$NAMESPACE" create secret generic batch-s3 \
  --from-file="secret-access-key=$S3_SECRET_FILE"
kubectl --context "$CTX" -n "$NAMESPACE" create secret generic batch-proxy-token \
  --from-file="token=$PROXY_TOKEN_FILE"
kubectl --context "$CTX" -n "$NAMESPACE" create secret generic batch-sealing \
  --from-file="k1.key=$WORK/k1.key"
```

The token represents a trusted authenticating proxy. This guide exercises it over
localhost port-forwarding. Before exposing an API outside the cluster, put it
behind authentication that sets `x-tenant-id` and the token, and strips spoofed
client copies. Leave `tenancy.default_tenant` unset: setting it disables this token
check. Keep the sealing key for as long as unfinished batches need it.

### 3. Start the transport processor and gateway

```bash
kubectl --context "$CTX" -n "$NAMESPACE" apply -f "$WORK/llm-d-async.yaml"
kubectl --context "$CTX" -n "$NAMESPACE" rollout status deployment/llm-d-async --timeout=5m
helm lint rust/deploy/chart/batch-gateway -f "$VALUES"
helm template batch-gateway rust/deploy/chart/batch-gateway \
  -n "$NAMESPACE" -f "$VALUES" > "$WORK/gateway.yaml"
kubectl --context "$CTX" -n "$NAMESPACE" apply --dry-run=server -f "$WORK/gateway.yaml"
helm upgrade --install batch-gateway rust/deploy/chart/batch-gateway \
  --kube-context "$CTX" -n "$NAMESPACE" -f "$VALUES" --wait --timeout 10m
kubectl --context "$CTX" -n "$NAMESPACE" get pods
```

Every gateway Deployment runs migrations before serving. Existing compatible
schema migrations are applied once even when initContainers run concurrently.
The API and worker do no serving-time DDL.

For a backend-only installation intended for Praxis or Envoy, add
`--set deployments.api.enabled=false` to both Helm rendering and installation
commands, then continue directly to that guide's deployment steps. Worker and GC
stay enabled. You can also complete standalone verification first and switch later.

## Verify

In a second terminal, using the same context and namespace values:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" port-forward service/batch-gateway-api 18000:8000
```

In the original terminal:

```bash
export BASE_URL=http://127.0.0.1:18000
bash rust/deploy/guides/smoke.sh
jq '{id,status,request_counts,output_file_id,error_file_id}' "$WORK/batch.json"
cat "$WORK/output.jsonl"
```

Success means `completed`, two completed requests, zero failed requests, and two
output records with matching custom IDs and HTTP 200 responses. The model's exact
text is not asserted. The script stops after a bounded polling period and retains
the JSON responses for diagnosis.

Inspect operational health separately:

```bash
kubectl --context "$CTX" -n "$NAMESPACE" logs deployment/batch-gateway-worker --tail=100
kubectl --context "$CTX" -n "$NAMESPACE" port-forward deployment/batch-gateway-worker 19090:9090
# In another terminal:
curl --fail http://127.0.0.1:19090/ready
curl --fail http://127.0.0.1:19090/metrics
```

For takeover, cancellation, fairness and trace checks on a dedicated GPU test
stack, use the [cluster acceptance runner](../../README.md#end-to-end-on-a-gpu-cluster).
Its default model and routing assumptions differ from this arbitrary existing
llm-d endpoint; do not treat a green two-line smoke test as a load-test result.

## Cleanup

Stop the port-forward processes with Ctrl-C. If continuing to an embedded guide,
keep the backend running. Otherwise:

```bash
helm uninstall batch-gateway --kube-context "$CTX" -n "$NAMESPACE" --wait
kubectl --context "$CTX" -n "$NAMESPACE" delete -f "$WORK/llm-d-async.yaml"
kubectl --context "$CTX" -n "$NAMESPACE" delete secret \
  batch-postgres batch-redis batch-s3 batch-proxy-token batch-sealing
kubectl --context "$CTX" delete namespace "$NAMESPACE"
```

Delete the namespace only if it was created for this guide. Helm does not remove
the external database, bucket objects or broker data. After unfinished work has
stopped, retire this installation's database, S3 prefix and queue keys through
your backend administration tools. Preserve them and the sealing keys if you
intend to resume the deployment. No cluster-scoped resources are created here.

## Troubleshooting

| Symptom | Check |
| --- | --- |
| Migration initContainer fails | `kubectl logs POD -c migrate`; database URL, DDL grants and TLS CA |
| API returns 401 | Both trusted headers; unset `default_tenant`; token Secret matches the caller |
| Batch stays validating/in progress | Worker logs, matching queue names, llm-d-async readiness and the inference URL |
| Lines fail with model errors | `MODEL` is a served name at the llm-d endpoint; inspect output/error JSONL |
| Files appear missing on another replica | Identical bucket, prefix and endpoint across API/worker/GC; no per-pod filesystem store |
| Pending pods or image pulls fail | Registry credentials, image architecture and pod resource requests |

## Tuning and alternatives

The sample admits 16 MiB input files and four concurrent batches per worker. Size
connections and memory before raising limits; see [role scaling](../../README.md#scaling-the-roles).
Use digest-pinned image references for repeatable promotion. SQL transport, GCS,
key rotation, dedicated migration credentials and tracing are covered in the
[deployment reference](../../README.md). The [SQL E2E values](../../e2e/gateway/values-sql.yaml)
and [processor manifest](../../e2e/manifests/llm-d-async-sql.yaml) must be changed
together; start the SQL processor before the Rust worker so its transport schema
exists.
