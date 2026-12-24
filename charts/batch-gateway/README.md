# Batch Gateway Helm Chart

This Helm chart deploys the Batch Gateway on a Kubernetes cluster, which includes:
- **API Server**: REST API server for file and batch management
- **Processor**: Background processor for batch job execution
- **Garbage Collector**: Periodic cleanup of expired jobs and files

## Prerequisites

- Kubernetes 1.21+
- Helm 3.0+

## Components

### API Server (batch-gateway-apiserver)
The API server provides a REST API for managing files and batch jobs.

### Processor (batch-gateway-processor)
The processor is a background worker component that polls for and processes batch jobs.

For TLS to HTTPS inference backends (custom CA, mTLS, mounting certificate Secrets), see the [Processor inference TLS guide](../../docs/guides/processor-inference-tls.md).

### Garbage Collector (batch-gateway-gc)
The garbage collector periodically cleans up expired jobs and files.

## Installing the Chart

### From OCI registry (recommended for releases)

The chart is published to GitHub Container Registry for each release. Use `--version` with the **chart semver** (same as `Chart.yaml` `version`: the git tag **without** `v`, e.g. `v1.0.0` → `1.0.0`):

```bash
helm install batch-gateway oci://ghcr.io/llm-d/charts/batch-gateway --version 1.0.0
```

Replace `1.0.0` with the version you need. Image tags in the published chart are pinned to the release version.

### From source

To install the chart with the release name `my-release`:

```bash
helm install my-release ./charts/batch-gateway
```

This will deploy the API server, processor, and garbage collector by default.

## Uninstalling the Chart

To uninstall/delete the `my-release` deployment:

```bash
helm uninstall my-release
```

## Upgrading the Chart

To upgrade an existing release with new values:

```bash
# Upgrade with a values file
helm upgrade my-release ./charts/batch-gateway -f my-values.yaml

# Or use --set
helm upgrade my-release ./charts/batch-gateway \
  --set apiserver.replicaCount=5

# View what would change before upgrading
helm upgrade my-release ./charts/batch-gateway \
  -f my-values.yaml \
  --dry-run --debug
```

### Upgrading to Batch Gateway v1.2: prepare an existing PostgreSQL Secret

The chart does not create this Secret. The existing release refers to an application Secret through `global.secretName`;
that Secret was created outside Helm and contains the `postgresql-url` key. Find its name with:

```bash
helm get values <release-name> --namespace <namespace> --all -o jsonpath='{.global.secretName}'
```

Before upgrading to Batch Gateway v1.2, inspect that Secret when its `postgresql-url` value omits `sslmode`:

```bash
kubectl get secret <secret-name> -o jsonpath='{.data.postgresql-url}' | base64 -d
```

pgx treats an omitted `sslmode` as `prefer`, which can fall back to plaintext.
Before the upgrade, update the `postgresql-url` key in the existing Secret:

- For a TLS database, use `sslmode=require`, `sslmode=verify-ca`, or `sslmode=verify-full`. These values work with both TLS 1.2 and TLS 1.3.
- For an intentional local plaintext database, use `sslmode=disable`.

```bash
kubectl patch secret <secret-name> \
  --namespace <namespace> \
  --type merge \
  -p '{"stringData":{"postgresql-url":"postgresql://<user>:<password>@<host>:5432/<database>?sslmode=require"}}'
```

Above command shows `sslmode=require` as one valid example. Replace it with `verify-ca` or `verify-full` when certificate verification is required.

Use `?sslmode=...` when the URL has no query string. If it already has one,
use `&sslmode=...` instead. The patch changes only the `postgresql-url` key and leaves the other Secret keys unchanged.

If a Batch Gateway-connected PostgreSQL endpoint supports TLS 1.2 but not TLS 1.3, also set in chart:

```yaml
global:
  clientTLS:
    minVersion: "VersionTLS12"
```

With that compatibility mode, omitted `sslmode`, `sslmode=prefer` and `sslmode=allow` can still use plaintext; use one of the explicit TLS modes to require TLS.

In async dispatch, the external Async Processor uses its own `ap.tls.minVersion` for the inference gateway and its own queue connections.
Set that value separately when those endpoints support TLS 1.2 but not TLS 1.3.
For a TLS 1.2-only endpoint shared by both components, set Batch Gateway to `global.clientTLS.minVersion: "VersionTLS12"` and Async Processor to `ap.tls.minVersion: "1.2"`.

If an existing release sets `apiserver.tls.cipherSuites`, set `apiserver.tls.minVersion: "VersionTLS12"` before upgrading or remove the
cipher-suite list. Cipher suites apply only to TLS 1.2; the chart rejects them with the TLS 1.3 default.

### What a rolling upgrade does

Any `helm upgrade` or `helm rollback` that changes an image, a pod template or a
component's ConfigMap replaces that component's pods under the default
strategies below. A rollback uses the target revision's strategy.

| Component | How pods are replaced | What to expect |
|-----------|-----------------------|----------------|
| API server (Deployment) | `apiserver.strategy`, default `RollingUpdate` with `maxUnavailable: 0`: a new pod is Ready before an old one is removed. | An old pod stops listening when it receives SIGTERM and lets open requests finish for up to `apiserver.config.apiShutdownTimeoutSeconds`. A request sent to it before the Service or gateway drops the endpoint is refused and has to be retried. |
| Processor (StatefulSet) | `processor.updateStrategy`, default `RollingUpdate`: one pod at a time, and a pod is deleted before its replacement starts. | A pod that receives SIGTERM stops taking new jobs, interrupts the jobs it is running and waits up to `processor.config.shutdownTimeout` for them to stop. Their batches stay non-terminal. The replacement pod has the same name and recovers them when it starts. With one replica, no batch makes progress while the pod restarts. |
| Garbage collector (Deployment) | `gc.strategy` defaults to `RollingUpdate` with `maxSurge: 0` and `maxUnavailable: 1`. Kubernetes scales down the old ReplicaSet before scaling up the new one. | Collection and orphan reconciliation can pause. The old pod may still be terminating when its replacement starts. Use `gc.strategy.type: Recreate` if the replacement must wait for the old pod to exit. |

**Switching strategies from 1.1.0.** If the old chart omitted the strategy,
Kubernetes can retain its default `rollingUpdate` settings and reject a direct
switch to `Recreate` or `OnDelete`. First upgrade with the rolling defaults
above. Then set the desired strategy in a second upgrade. With server-side
apply, use the same field manager so it can remove the fields it set.

If the collectors must never overlap during this migration, set
`gc.replicaCount: 0` for the first upgrade. Wait for the old GC pod to exit,
then set `gc.replicaCount: 1` and `gc.strategy.type: Recreate` together.

If a processor pod does not come back, for example after a scale-down, the
garbage collector's reconciler requeues its resumable batches. On pickup, a
processor finalizes a cancelling batch as `cancelled`, one past its completion
window as `expired`, or one over its recovery-attempt budget as `failed`;
otherwise it resumes processing. For non-resumable batches, including those
interrupted before activation, the reconciler directly marks cancelling batches
`cancelled`, marks overdue batches `failed`, and requeues the rest. The
reconciler runs when the processor StatefulSet reaches its desired number of
ready pods, and every `gc.config.reconciler.interval`.

The chart fails to render when a grace period cannot cover the component's
shutdown:

- `apiserver.terminationGracePeriodSeconds` must be at least
  `apiserver.config.apiShutdownTimeoutSeconds` plus
  `apiserver.config.observabilityShutdownTimeoutSeconds` plus 10; a timeout of
  0 or less counts as 60. The 10 s are for what follows the two servers'
  shutdown: the process waits up to 5 s for its serve loop and up to 5 s to
  flush traces. With the default timeouts of 60 s each the minimum is 130; the
  default is 150. An upgrade with `--reuse-values` from a release that used the
  earlier default of 120 has to set it to 130 or more.
- `processor.terminationGracePeriodSeconds` must be at least
  `processor.config.shutdownTimeout`. The check reads a timeout written in
  whole hours, minutes and seconds (`30s`, `1m30s`); other forms are not
  checked.

With more than one replica, the API server and the processor each get a
PodDisruptionBudget (`podDisruptionBudget.maxUnavailable`, default `1`). It
limits voluntary evictions such as a node drain; it does not change how
`helm upgrade` replaces pods. Set `podDisruptionBudget.enabled: false` to leave
it out.

## Configuration

For a complete list of parameters, see [values.yaml](./values.yaml).

### Additional inference endpoints

Batch Gateway accepts the standard OpenAI Batch API endpoints by default. To use an endpoint supplied by an OpenAI-compatible backend, add it explicitly to the shared allowlist:

```yaml
global:
  extraEndpoints:
    - /v1/classify
    - /v1/pooling
```

The chart renders this list into both the API server and processor configurations. Each value must be a canonical absolute path beginning with exactly one slash. Paths cannot contain a host, query string, fragment, escaped path, dot segments, or repeated slashes. A trailing slash is allowed only for the root path `/`. Invalid values cause startup validation to fail.

For a rolling upgrade, enable new endpoints on processors before API servers can accept batches that use them:

1. Set `processor.config.extraEndpoints` and wait for the processor rollout to complete.
2. Set `global.extraEndpoints`, which enables the endpoints for the API server as well.
3. Reset `processor.config.extraEndpoints` to `null` so it inherits the global value.

Both `processor.config.extraEndpoints` and `apiserver.config.batchAPI.extraEndpoints` default to `null`, meaning they inherit `global.extraEndpoints`. Setting either override to a list replaces the global value for that component; an explicit `[]` disables configured extensions for that component.

#### Removing endpoints and rolling back

The processor validates batches against its current endpoint allowlist. Removing an endpoint can therefore cause previously accepted batches to fail preprocessing, including batches still waiting in the queue.

To remove an endpoint safely:

1. Set `processor.config.extraEndpoints` explicitly to the full list of currently supported extensions, including the endpoint being removed. Wait for the processor rollout to complete.
2. Remove the endpoint from `global.extraEndpoints`. If `apiserver.config.batchAPI.extraEndpoints` is explicitly configured, remove it from that list too. Keep the processor override unchanged. Wait for all API-server replicas to finish rolling out so no replica accepts new batches for the removed endpoint.
3. Wait until all previously accepted batches using that endpoint, across all tenants, reach a terminal state: `completed`, `failed`, `expired`, or `cancelled`. Include queued and validating batches when checking for unfinished work. Keep the processor override and backend endpoint available during this period.
4. Remove the endpoint from `processor.config.extraEndpoints`, or reset the override to `null` to inherit the reduced global list. Wait for the processor rollout to complete.

Follow the same drain procedure before rolling back to a processor version that does not support the endpoint. A direct Helm rollback may restore an older allowlist or processor image before accepted batches finish.

This procedure requires operator coordination. Accepted batches do not retain a snapshot of the allowlist that was active when they were created.

The endpoint remains batch-scoped: every request URL in the input JSONL must exactly match the endpoint declared when creating the batch. The configured path is forwarded unchanged in synchronous and asynchronous dispatch modes. Omitting `global.extraEndpoints` preserves the default OpenAI-only behavior.

#### Media endpoints

`/v1/audio/transcriptions`, `/v1/audio/translations` (vLLM) and `/v1/images/edits` (vllm-omni) accept only `multipart/form-data`, so they need `processor.config.dispatchMode: async` and an llm-d Async with the `s3_multipart` request transform (llm-d/llm-d-async#548). The transform rewrites each JSON batch line into the multipart body; configure it with `ap.transformConfig` on the llm-d Async release and give it storage credentials through `ap.env`. A processor in sync mode refuses to start when `extraEndpoints` lists one of them. Like the transform, the gateway recognizes these endpoints by path suffix, so the same rules apply when one is enabled under a prefix (for example `/api/v1/audio/transcriptions`).

Input lines reference media as `s3://bucket/key` or as `data:` URLs:

- Transcriptions and translations: `file` is the audio, an `s3://` reference or a base64 `data:` URL. `response_format` must be absent, `json`, or `verbose_json`.
- Image edits: `images` is a list of `{"image_url": ...}`, each an `s3://` reference or a base64 `data:image/` URL; `file_id`, a non-null `mask`, and caller-supplied `url`, `url[]`, `mask_image` or `reference_image` fields are rejected. `response_format` must be absent or `b64_json`.

An `s3://` reference into the gateway's files bucket must sit under the batch tenant's folder (`[prefix/]t-<hash>/`), so a batch can only read its own tenant's uploads; any other reference fails the batch at ingestion. This check needs the files store to be S3 (`global.fileClient.type: s3`); with any other files store there is no files bucket to guard. For every bucket and files store, an `s3://` reference whose key has a `.` or `..` segment (split on `/` or `\`) fails the batch at ingestion, matching the transform. References to other buckets are governed only by the transform's `allowedBuckets`, which every tenant can read: never list a bucket there that holds data any tenant must not see.

### Resumable pipeline tunables

`processor.config.resumable` tunes the durable pipeline that async dispatch always runs on — there is no enabled flag; `processor.config.dispatchMode` is the mode boundary.

| Key | Default | Description |
| --- | ------- | ----------- |
| `processor.config.resumable.leaseDuration` | `"5m"` | Ownership lease an activated batch holds in PostgreSQL; the owning processor renews it at half this interval. |
| `processor.config.resumable.recoveryWindow` | `"5m"` | How long a resumed batch waits for a claimed in-flight result on the previous processor’s route before resubmitting that request. |
| `processor.config.resumable.checkpointConcurrency` | `64` | Bounds the parallel result checkpoints (one object-store PUT plus entry commits each) within one batch; a processor can hold `numWorkers` times this many. Tune it to the object store and the database: lower it when the object store throttles, and note that the resumable PostgreSQL pool caps the entry commits. |
| `processor.config.resumable.finalizeConcurrency` | `16` | Bounds the parallel result-object fetches during resumable finalization. |
| `processor.config.resumable.finalizeTimeout` | `"30m"` | Budget for one resumable finalization attempt. |

### PostgreSQL connection pools

Each pod opens several independent PostgreSQL connection pools from the same
URL:

| Component | Pools | Count |
| --------- | ----- | ----- |
| API server | batch, file, queue, events | 4 |
| Processor | batch, file, queue, resumable, events | 5 |
| GC | batch, file, queue, resumable | 4 |

By default each pool can grow to the pgx default of `max(4, number of CPUs)`
connections, or to `pool_max_conns` if the PostgreSQL URL sets it. The number
of CPUs is Go's `runtime.NumCPU()`: the CPUs visible to the process, normally
those of the node, not the pod's CPU limit. Set
`global.dbClient.postgresql.pool.maxConnections` to cap every pool:

```yaml
global:
  dbClient:
    postgresql:
      pool:
        maxConnections: 4
```

`0` (the default) leaves the pool size as parsed from the URL. A positive value
overrides the URL. Every pool is kept at 2 or more connections, the minimum a
pool needs for `LISTEN`, so a limit of `1` from either source is raised to `2`.
The limit applies to each pool separately, so budget the total against
PostgreSQL `max_connections`:

```text
pool limit = max(2, maxConnections)    when maxConnections > 0
           = max(2, pool_max_conns)    when maxConnections is 0 and the URL sets pool_max_conns
           = max(4, number of CPUs)    otherwise

  apiserver replicas × 4 × pool limit
+ processor replicas × 5 × pool limit
+ gc pods            × 4 × pool limit
+ processor replicas × asyncDispatch.maxConnections   (SQL async transport only)
+ other clients (llm-d-async dispatcher, migrations, monitoring)
< PostgreSQL max_connections
```

### Async inference queue transport

Set `processor.config.dispatchMode` to `async` and choose the queue transport
with `processor.config.asyncDispatch.transport`:

```yaml
processor:
  config:
    dispatchMode: async
    asyncDispatch:
      transport: sql
      resultPollTimeout: "30s"
      pollInterval: "1s"
      maxConnections: 8
      models:
        "llama-3":
          inferencePoolName: pool-a
          requestQueueName: request-sql
          resultQueueName: result-sql
```

`redis-sortedset` is the default and reads `redis-url` from the configured
Secret. `sql` uses the PostgreSQL URL already configured for `db_client` and
does not require Redis for the Batch Processor's async request/result queues.
Each processor replica opens its own SQL store pool; `maxConnections` caps that
pool (default 8). Budget `processor replicas × maxConnections` against
PostgreSQL `max_connections`, in addition to the gateway's other PostgreSQL
pools and the llm-d-async dispatcher's own SQL pool.
The separately deployed llm-d-async dispatcher must use the same transport,
queue names, and PostgreSQL Secret:

```yaml
ap:
  transport: sql
  transportConfig:
    urlSecret:
      name: batch-gateway-secrets
      key: postgresql-url
    result_queue_name: result-sql
    queues:
      - queue_name: request-sql
        igw_base_url: http://inference-gateway:80
```

Dispatch gates (`gate_type` and `gate_params`) belong to the llm-d-async
dispatcher queue configuration, not to `processor.config.asyncDispatch` in
this chart. For example, add `gate_type: prometheus-budget` and its
`gate_params` under the matching `queues` entry. The Batch Processor's
`requestQueueName` must equal the dispatcher's `queue_name`.

Most gates are transport-independent. Redis-specific gates still require
Redis; for SQL transport, use `sql-quota` instead of `redis-quota` when a
database-backed quota is needed. See the [llm-d-async dispatch gate reference](https://github.com/llm-d/llm-d-async/blob/main/docs/dispatch-gates.md)
for the supported gate types and parameters.

Quota gates (`redis-quota` and `sql-quota`) identify the tenant from request metadata
(`attribute`, default `userid`), and a request without it is not limited. Set
`processor.config.tenantMetadataKey` to the same key (for example `userid`) so
the processor adds the job's tenant ID to each async request. Every Batch API
job has a tenant: callers without the tenant header (`X-MaaS-Username` by
default) get the tenant `default`, so they share one quota bucket
(`quota:userid:default`) rather than going unlimited.

With `userid`, llm-d-async's default `random-robin` merge policy also sends the
tenant ID to the inference gateway in its fairness header
(`x-llm-d-inference-fairness-id`), where it may be recorded in access logs.
Prefer an opaque tenant ID over personally identifying values such as email
addresses, or set the merge policy's `fairness_header` to `""` to disable it.

The SQL transport is experimental and requires Batch Gateway and llm-d-async
images built with compatible upstream SQL producer support. On both transports,
a result stays leased until the Processor checkpoints it. If a Processor crashes
before checkpointing, the lease lapses and another Processor recovers the result
without re-running inference. SQL requires llm-d-async v1.1.0 or later
(migration `0002`); the gateway rejects an older schema.

### Signed GCS audio media

Audio batch requests keep using `body.file`. For signed GCS media, put the signed URL in `body.file`:

```json
{
  "custom_id": "audio-1",
  "method": "POST",
  "url": "/v1/audio/transcriptions",
  "body": {
    "model": "whisper",
    "file": "https://storage.googleapis.com/<bucket>/<object>?<signed-query>",
    "response_format": "json"
  }
}
```

For `/v1/audio/transcriptions` and `/v1/audio/translations`, the processor requires
`processor.config.dispatchMode: async`. Enable the endpoint through `global.extraEndpoints`, as
described in [Media endpoints](#media-endpoints). The processor validates the signed URL’s required V4 fields,
signature format, expiry, and host against `processor.config.asyncDispatch.gcsSignedURLHosts`.
Only signed `https://` GCS URLs from configured hosts are supported. Both GCS V4 signing
algorithms are accepted: `GOOG4-RSA-SHA256` and `GOOG4-HMAC-SHA256`.
The URL must remain valid beyond the batch deadline (`created_at + completion_window`). If it
expires at or before the deadline, the processor rejects that line with `invalid_request_error`.
Other requests in the batch can continue.

Set each model’s `processor.config.asyncDispatch.models.<model>.provider` to exactly match an
entry in the downstream transform’s `parameters.providers` list. Before dispatch, the processor
rewrites the signed GCS `body.file` value to `payload.gcs_uri` and sends `metadata.provider`;
llm-d-async’s `gcs_file_multipart` transform then downloads the object and sends the bytes to
vLLM as multipart `file` data. Existing `s3://` and inline `data:` `body.file` requests continue
to use llm-d-async’s `s3_multipart` transform.

Use an llm-d-async image built with `gcs_file_multipart` ([Async PR #566](https://github.com/llm-d/llm-d-async/pull/566)).
Adding the `gcs_file_multipart` entry to Async's `requestTransforms` makes startup fail if the image lacks that transform.
If the transform is loaded but no transform matches the request's provider, Async can forward the untransformed `gcs_uri` body to the inference backend.

```yaml
processor:
  config:
    dispatchMode: async
    asyncDispatch:
      gcsSignedURLHosts:
        - storage.googleapis.com
      models:
        whisper:
          inferencePoolName: whisper-pool
          provider: whisper-file
```

Configure the llm-d-async transform on its separately deployed chart. Add this entry to the existing `requestTransforms` list and keep the existing `s3_multipart` entry. Use a provider value unique to `gcs_file_multipart`; if `gcs_uri_multipart` also matches the same provider and runs first, it sends the URL as a multipart `url` field instead of downloading bytes for the `file` field:

```yaml
ap:
  transformConfig:
    requestTransforms:
      - name: gcs-media
        type: gcs_file_multipart
        parameters:
          providers: ["whisper-file"]
          allowedHosts: '["storage.googleapis.com"]'
          maxFileBytes: "4194304"
```

`parameters.maxFileBytes` is a hard per-file download cap, and `4194304` (4 MiB) is only an
example. Set it to at least the largest GCS audio object you accept, and budget Async memory
for roughly `maxFileBytes × active transform concurrency` before buffer overhead.

The transform downloads the GCS object with the signed URL, writes the bytes to the multipart
`file` field, and removes `gcs_uri` from the request sent to vLLM. For a virtual-hosted URL,
list the exact bucket hostname in both host settings. Treat signed URLs as secrets; do not copy
complete URLs into logs.

## Usage

### Method 1: Using a Custom Values File

```bash
cat > my-values.yaml <<EOF
apiserver:
  replicaCount: 3
  resources:
    requests:
      memory: 256Mi
      cpu: 200m
EOF

helm install batch-gateway ./charts/batch-gateway -f my-values.yaml
```

### Method 2: Using --set Flags

```bash
helm install batch-gateway ./charts/batch-gateway \
  --set apiserver.replicaCount=3 \
  --set apiserver.resources.requests.memory=256Mi
```

### Install on OpenShift

OpenShift uses Security Context Constraints (SCC) that assign UIDs dynamically. Override the podSecurityContext to use SCC-assigned UIDs:

```bash
cat > openshift-values.yaml <<EOF
apiserver:
  podSecurityContext: {}  # Let OpenShift SCC assign UIDs
  securityContext:
    allowPrivilegeEscalation: false
    capabilities:
      drop:
      - ALL
    readOnlyRootFilesystem: true

processor:
  podSecurityContext: {}  # Let OpenShift SCC assign UIDs
  securityContext:
    allowPrivilegeEscalation: false
    capabilities:
      drop:
      - ALL
    readOnlyRootFilesystem: true

gc:
  podSecurityContext: {}  # Let OpenShift SCC assign UIDs
  securityContext:
    allowPrivilegeEscalation: false
    capabilities:
      drop:
      - ALL
    readOnlyRootFilesystem: true
EOF

helm install batch-gateway ./charts/batch-gateway -f openshift-values.yaml
```

The chart will work with OpenShift's `restricted` SCC by default when podSecurityContext is empty.

## Accessing the Services

### API Server

For ClusterIP service type (default):

```bash
export POD_NAME=$(kubectl get pods -l "app.kubernetes.io/component=apiserver" -o jsonpath="{.items[0].metadata.name}")
kubectl port-forward $POD_NAME 8080:8000 8081:8081
curl http://localhost:8080/v1/batches  # API port
curl http://localhost:8081/health       # health check port
```

### Processor

The processor is a background worker and does not expose a service. To view logs:

```bash
kubectl logs -l "app.kubernetes.io/component=processor" -f
```

## Exposing the API Server

The chart creates a ClusterIP Service by default. To expose it externally, create your own Ingress or HTTPRoute.

### Using Ingress

```yaml
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: batch-gateway-ingress
  annotations:
    cert-manager.io/cluster-issuer: letsencrypt-prod
spec:
  ingressClassName: nginx
  rules:
  - host: api.example.com
    http:
      paths:
      - path: /
        pathType: Prefix
        backend:
          service:
            name: <release-name>-batch-gateway-apiserver
            port:
              number: 8000
  tls:
  - hosts:
    - api.example.com
    secretName: batch-gateway-tls
```

### Using Gateway API HTTPRoute

```yaml
apiVersion: gateway.networking.k8s.io/v1
kind: HTTPRoute
metadata:
  name: batch-gateway-route
spec:
  parentRefs:
  - name: my-gateway
    namespace: gateway-system
  hostnames:
  - api.example.com
  rules:
  - backendRefs:
    - name: <release-name>-batch-gateway-apiserver
      port: 8000
```

### Restricting access with a NetworkPolicy

The API server trusts the tenant header set by the auth proxy, so nothing else should reach its API port. Enable the NetworkPolicy and list the gateway's pods (e.g. `my-gateway` in `gateway-system`, as in the HTTPRoute above):

```yaml
apiserver:
  networkPolicy:
    enabled: true
    api:
      from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: gateway-system
          podSelector:
            matchLabels:
              gateway.networking.k8s.io/gateway-name: my-gateway
    observability:
      from:
        - namespaceSelector:
            matchLabels:
              kubernetes.io/metadata.name: monitoring
```

Use your own namespaces and labels. Without the `podSelector`, every pod in the gateway's namespace could reach the API port. `api.from` is required when the policy is enabled. An empty `observability.from` allows no peer on the observability port; kubelet probes keep working. The policy has an effect only with a network plugin that enforces `NetworkPolicy`.

## Health Checks

### API Server
- **Liveness Probe**: `GET /health` on port 8081
- **Readiness Probe**: `GET /ready` on port 8081

### Processor
- **Liveness Probe**: `GET /health` on port 9090
- **Readiness Probe**: `GET /ready` on port 9090

## Monitoring & Dashboards

### Prometheus Metrics

Enable ServiceMonitor/PodMonitor for automatic Prometheus scraping:

```yaml
apiserver:
  serviceMonitor:
    enabled: true

processor:
  podMonitor:
    enabled: true
```

Requires the [Prometheus Operator](https://github.com/prometheus-operator/prometheus-operator) (included in OpenShift Monitoring).

### Prometheus Alerts

Enable built-in alert rules:

```yaml
prometheusRule:
  enabled: true
```

### Grafana Dashboards

The chart includes pre-built dashboards in `charts/batch-gateway/dashboards/`:
- **apiserver.json** — request rate, error rate, latency, in-flight requests
- **processor.json** — job throughput, queue wait, worker utilization, per-model metrics

**Option 1: Grafana sidecar (Kubernetes/OpenShift)**

Enable the dashboard ConfigMap and configure Grafana's sidecar to auto-load it:

```yaml
grafana:
  dashboards:
    enabled: true
```

The ConfigMap is labeled `grafana_dashboard: "1"` for sidecar discovery.

**Option 2: Manual import (any Grafana instance)**

1. Copy the JSON file from `charts/batch-gateway/dashboards/`
2. In Grafana UI: Dashboards → Import → paste JSON
3. Select your Prometheus datasource

**Option 3: OpenShift with Grafana Operator**

If the [Grafana Operator](https://github.com/grafana/grafana-operator) is installed, create a `GrafanaDashboard` CR referencing the JSON. This is not automated by the chart yet — see [#176](https://github.com/llm-d/llm-d-batch-gateway/issues/176) for updates.

## Security

The chart follows security best practices:
- Runs as non-root user (UID 65532 from Dockerfile by default)
- Uses read-only root filesystem
- Drops all Linux capabilities
- Prevents privilege escalation
- Uses seccomp RuntimeDefault profile

### OpenShift Compatibility

The chart is compatible with OpenShift's Security Context Constraints (SCC):
- Set `podSecurityContext: {}` to allow OpenShift to assign UIDs from the namespace range
- The minimal `securityContext` (drop all capabilities, no privilege escalation, read-only filesystem) works with the `restricted` SCC
- No additional SCC configuration is required

## License

Copyright 2026 The llm-d Authors

Licensed under the Apache License, Version 2.0.
