# Deploying the Rust batch gateway

For step-by-step cluster recipes, start with the [deployment guides](guides/README.md):
[standalone](guides/batch-serving/README.md), [Praxis](guides/praxis/README.md), or
[Envoy](guides/envoy/README.md). The reference below covers chart settings and the
self-contained GPU acceptance stack.

For durable storage and worker, dispatcher, database, and broker crash drills,
see [real-cluster qualification](qualification/README.md).

`chart/batch-gateway/` is the Helm chart. `e2e/` brings up a full stack (Postgres, Valkey,
SeaweedFS, vLLM on two GPUs (one for the audio variant), llm-d-async, and for the gateway variant an Istio Gateway, the
llm-d-router endpoint picker and Jaeger) in one namespace and runs the acceptance test.
Recipes below run from `rust/`.

## Image

One image runs every role: `batch-gateway --config FILE`, uid 65532, built from
`difftest/Containerfile.rust` (UBI 10.2, system OpenSSL) with `docker build -f
difftest/Containerfile.rust .`, or for amd64 on a cluster with `just e2e-build CONTEXT NS TAG`
(buildit; the last stdout line is `repo@sha256:...`). New quay repositories are private: set
`imagePullSecrets`.

## Installing the chart

The `config` value is the gateway configuration file (`crates/batch-gateway/config.example.yaml`)
passed through verbatim. The chart renders one ConfigMap per Deployment and sets `roles` from the
Deployment entry; do not set `config.roles`. Container ports come from `config.api.listen` and
`config.observability.listen`; the grace period from `config.api.shutdown_timeout`. `compat: go`
sets `compat` in every Deployment's config, giving the options in
[operations.md](../docs/operations.md#go-compatibility) Go's values; leave `config.compat` unset
when using it: the chart refuses both.

`helm upgrade --install batch-gateway chart/batch-gateway -n NS -f my-values.yaml`.

Required secrets, delivered as files through `secretFiles` (`VARIABLE: {secretName, key}`; the
chart mounts the key and sets `VARIABLE_FILE`):

| Variable | Setting | When |
|---|---|---|
| `BATCH_GATEWAY_POSTGRES_URL` | `postgres.url` | always |
| `BATCH_GATEWAY_S3_SECRET_ACCESS_KEY` | `store.s3.secret_access_key` | S3 with static keys |
| `BATCH_GATEWAY_GCS_SERVICE_ACCOUNT_KEY` | `store.gcs.service_account_key` | GCS with a key |
| `BATCH_GATEWAY_WORKER_REDIS_URL` | `worker.transport.url` | `transport.kind: redis` |
| `BATCH_GATEWAY_WORKER_SQL_URL` | `worker.transport.url` | `transport.kind: sql` |

`devSecrets` and `sealing.devKeys` create them from values, for development only. Probes:
`/health` (liveness, startup) and `/ready` (Postgres and schema version) on the observability
port, over HTTPS when `config.observability.tls` is set, which also serves `/metrics`
(`serviceMonitor.enabled: true`).

## Schema migrations

Every Deployment runs `batch-gateway migrate` as an initContainer named `migrate`, with the
same config, secret files and extra env, so its pods start only against a current schema;
concurrent runs apply each migration once. The serving containers run no DDL. Set
`migrations.postgresUrl.secretName` (and `key`) to a Secret holding the URL of a role with DDL
grants: the initContainer reads it as `BATCH_GATEWAY_POSTGRES_URL` instead, and the serving
containers can use a role limited to `SELECT, INSERT, UPDATE, DELETE`. `migrations.resources`
sizes the initContainer. With `migrations.enabled: false`, run `batch-gateway migrate` before
each upgrade yourself; pods refuse to start until it has run. The chart uses no Helm hooks.
Grants, rolling upgrades and adoption of earlier schemas:
[operations.md](../docs/operations.md#schema-migrations).

## Proxy token

Unless `config.tenancy.default_tenant` is set, every API request must carry the shared token
of the authenticating proxy in `config.tenancy.proxy_token_header` (default `X-Gateway-Token`),
or it gets 401, as with the Go gateway. Deployments running the api role refuse to start
without the token. `proxyToken.secretName` names a Secret whose `proxyToken.key` (default
`token`) holds it; the chart mounts it into those Deployments only, at
`proxyToken.mountPath`, and sets `BATCH_GATEWAY_PROXY_TOKEN_FILE`. Create one with
`openssl rand -hex 32 | tr -d '\n' > token && kubectl create secret generic NAME --from-file=token`.
For development, `devSecrets: {BATCH_GATEWAY_PROXY_TOKEN: ...}` works too.

## Tracing

`tracing.otlpEndpoint` (OTLP gRPC, plaintext) turns span export on for every Deployment; each
gets a `tracing` section with service name `<serviceNamePrefix>-<name>` (`batch-gateway-api`,
`batch-gateway-worker`, `batch-gateway-gc`) and `tracing.sampler` (`{kind: always_on}`, or
`parent_based_ratio` or `ratio` with a `ratio` from 0 to 1; pass numbers with `--set-json`).
A `deployments.<name>.tracing` entry replaces any of `otlpEndpoint`, `serviceName` and
`sampler` for that Deployment. Leave `config.tracing` unset: the chart refuses both. Trace
context reaches llm-d-async whether or not spans are exported ([operations.md](../docs/operations.md#tracing)).

## Sealing keys

Pass-through headers are sealed at rest; the gateway refuses to start with sealing enabled and no
key. Keys live in a Secret named by `sealing.secretName`, mounted at `/etc/batch-gateway/sealing`
with mode 0440 and group 65532 (the pod `fsGroup`, which a non-root reader of a Secret volume
needs; the gateway logs a warning that the key file is group-readable). Generate a key with
`openssl rand -hex 32 > k1.key` and store it with `kubectl create secret generic NAME
--from-file=k1.key`. `config.sealing.symmetric.keys` lists `{id: k1, file: /etc/batch-gateway/sealing/k1.key}` with
`active_key: k1`. To rotate: add `k2.key` to the Secret and `k2` to `keys` and upgrade, so every
pod can open both; then set `active_key: k2` and upgrade; remove `k1` once every batch sealed
under it is terminal (headers are cleared at terminal status, so wait at least the longest
`completion_window` accepted, `batches.max_completion_window`). The `kem` scheme takes PEM keys
the same way (rustdoc of `batch_gateway_core::sealing`); the api role seals and needs only
`public_key_file`, the worker opens and needs the private key.

## Transport and llm-d-async

The worker dispatches every batch line through llm-d-async and reads results from one result
route (`worker.transport.result_queue`) shared by all worker replicas. Working v1.1.0 examples:
`e2e/manifests/llm-d-async-{redis,sql}.yaml`.

- `redis` (redis-sortedset): standalone Redis or Valkey only (no Cluster or Sentinel), with
  `maxmemory-policy noeviction`.
- `sql`: Postgres, no Redis. The llm-d-async processor owns the schema and applies migrations at
  startup, so start (and upgrade) llm-d-async before the gateway worker. It can share the
  gateway's Postgres server; use a separate database.

llm-d-async requirements:
- Every queue named in `worker.routing` (`models.*.queue`, `default_route.queue`) is a
  `queue_name` in the llm-d-async transport config, with `igw_base_url` pointing at the
  inference gateway or model server. The gateway sets each request's path from the batch endpoint.
- No queue entry sets `result_queue_name`: it overrides the per-message route the gateway sets.
  The top-level `result_queue_name` may equal `worker.transport.result_queue`.
- The processor needs Kubernetes client configuration even with `--metrics-endpoint-auth=false`:
  give it a service account (no RBAC needed with auth off).
- `--request-timeout` (default 5m) bounds one inference request; raise it for long generations.

## Scaling the roles

`deployments` holds one entry per Deployment; each role runs in at most one enabled entry.
`api` is stateless; scale replicas freely (a PodDisruptionBudget covers it). `worker` replicas
share batches through Postgres leases, each running up to `worker.max_concurrent_batches`. `gc`
needs one replica; more are safe. To run everything in one process, disable `api`, `worker` and
`gc` and enable `combined`. Budget Postgres connections: pods times `postgres.max_connections`,
plus, for each worker pod on `sql`, `worker.transport.max_connections` (default 8) for every
distinct request queue in `worker.routing`: the worker opens one pool per queue against
`worker.transport.url`. The filesystem store needs a
single combined replica and a volume (`extraVolumes`, `extraVolumeMounts`).

## Network isolation

`networkPolicy.enabled: true` creates a NetworkPolicy for each enabled gateway deployment,
including combined roles. Selectors include the Helm release and component. Defaults deny
all ingress and allow only TCP/UDP DNS to `kube-system` pods labelled `k8s-app: kube-dns`.
Configure dependency egress **before enabling**: init-container migrations need PostgreSQL
access too. API ingress applies only to deployments with the `api` role; metrics ingress
applies to every role. Ports follow the actual configured listeners, even when the Service
uses a different frontend port.

Example overlay (replace namespaces and pod labels with those used by your installation):

```yaml
networkPolicy:
  enabled: true
  apiIngress:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: ingress-system
      podSelector:
        matchLabels:
          app: ingress-gateway
  metricsIngress:
    - namespaceSelector:
        matchLabels:
          kubernetes.io/metadata.name: monitoring
      podSelector:
        matchLabels:
          app.kubernetes.io/name: prometheus
  egress:
    # podSelector alone selects pods in the gateway's namespace.
    - to:
        - podSelector: {matchLabels: {app: postgres}}
      ports: [{protocol: TCP, port: 5432}]
    - to:
        - podSelector: {matchLabels: {app: seaweedfs}}
      ports: [{protocol: TCP, port: 8333}]
    # Needed for Redis transport; SQL transport uses PostgreSQL above.
    - to:
        - podSelector: {matchLabels: {app: valkey}}
      ports: [{protocol: TCP, port: 6379}]
```

Add egress for external object storage, OIDC/JWKS, credential providers, telemetry collectors,
and any other configured outbound services. A peer's namespace and pod selectors in the same
list item are ANDed. `egress` contains Kubernetes egress rules: a rule with only `ports`
permits those ports to every destination, while one with only `to` permits every port to those
peers. The chart rejects empty peer objects and empty individual rules; an empty top-level
`egress: []` adds no allowances. With `dns.enabled: false` too, all egress is denied.

For external services use appropriate `ipBlock` CIDRs or your CNI's DNS-aware policy resources;
standard NetworkPolicy cannot select hostnames. Adjust `dns` selectors for your cluster. For
NodeLocal DNS, disable the default DNS rule and add TCP/UDP 53 egress to the node-local resolver
address using your CNI's supported approach. Service address translation can affect how
`ipBlock` rules behave, so test the actual Service path.

Enforcement requires a NetworkPolicy-capable CNI. Policies are additive: another policy may
still grant traffic, and dependency pods with ingress isolation must allow the gateway as a
source. These policies select this chart's pods only; deploy corresponding policies for
separately managed Praxis, Envoy and llm-d-async pods.

Before rollout, render with `helm template`, validate with a server dry-run, and test both
allowed and denied connections from labelled pods. Verify migration startup, API access,
metrics scraping, and a complete batch. Port-forward success does not verify pod-to-pod
policy enforcement. If an allowlist breaks connectivity, restore the previous values or set
`networkPolicy.enabled: false` for this release while correcting the rules.

See the [Kubernetes NetworkPolicy reference](https://kubernetes.io/docs/concepts/services-networking/network-policies/)
for CNI and traffic limitations.

## Embedded in praxis

The praxis filters serve only the Files and Batch HTTP APIs. Alongside them run this chart with
`deployments.api.enabled: false` (worker and gc), pointed at the same Postgres database and
tables, the same byte store, and a sealing keyring that opens what the filters seal; plus
llm-d-async and its broker.

## End to end on a GPU cluster

Cluster-mutating steps are marked (M). Each takes the kube context and namespace explicitly.

```sh
just deploy-check                                                     # lint, chart tests, shellcheck, mypy
just deploy-dry-run coreweave wseaton-batch-rs redis          # client-side dry run
IMG=$(just e2e-build coreweave weaton-dev rs-e2e-1 | tail -1) # (M) builder pod, image push
just e2e-deploy coreweave wseaton-batch-rs redis "$IMG" \
  --pull-secret-from weaton-dev/quay-wseaton-pull                     # (M) namespace, secrets, stack
just e2e-test coreweave wseaton-batch-rs                      # port-forward, acceptance, SDK
just e2e-teardown coreweave wseaton-batch-rs                  # (M) vLLM first, then the rest
just e2e-delete-namespace coreweave wseaton-batch-rs          # (M) only namespaces e2e created
```

For the other transport, tear down (or use another namespace) and deploy with `sql`.

### Gateway variant

`--variant gateway` (or the `e2e-deploy-gateway` and `e2e-test-gateway` recipes) puts the
llm-d-router endpoint picker between llm-d-async and vLLM and exports spans from every hop:

| Piece | From | Notes |
|---|---|---|
| Jaeger 2.23.0 | `e2e/manifests/jaeger.yaml` | in-memory; OTLP on `jaeger:4317`, query on `:16686` |
| Istio Gateway `e2e-inference-gateway` | `e2e/manifests/gateway.yaml` | existing `istio` GatewayClass; istiod creates its ClusterIP Service `e2e-inference-gateway-istio` |
| InferencePool, endpoint picker, HTTPRoute, InferenceObjectives | `llm-d-router-gateway` v1.1.0 chart (digest-pinned in `e2e/run.sh`), release `e2e-router`, values `e2e/router/values.yaml` | `FailClose`; flow control with bands `interactive` 100, `batch` -10 (round-robin), `batch-strict` -20 (global-strict control), `batch-ttl` -30 (5s TTL); metrics auth off, so nothing cluster-scoped |
| vLLM | `e2e/manifests/vllm-gateway.yaml` | no Service, `--max-num-seqs 8`, spans to Jaeger, also served as `e2e-strict` and `e2e-ttl` |
| llm-d-async | `e2e/manifests/llm-d-async-gateway-{redis,sql}.yaml` | `igw_base_url` the Istio gateway, `--concurrency=256`, spans to Jaeger |
| gateway | `e2e/gateway/values-gateway.yaml` | span export, objective `batch` by default, `batch-strict` for model `e2e-strict`, `batch-ttl` for `e2e-ttl` |

```sh
just deploy-dry-run coreweave wseaton-batch-rs redis gateway             # client-side dry run
just e2e-deploy-gateway coreweave wseaton-batch-rs redis "$IMG" \
  --pull-secret-from weaton-dev/quay-wseaton-pull                          # (M)
just e2e-test-gateway coreweave wseaton-batch-rs --skip-sdk               # port-forwards, scenarios
just e2e-deploy coreweave wseaton-batch-rs redis "$IMG"                  # (M) back to direct
```

### Audio variant

`--variant audio` (or the `e2e-deploy-audio` and `e2e-test-audio` recipes) is the direct variant
with `openai/whisper-small` on one GPU and llm-d-async's `gcs_file_multipart` and `s3_multipart`
transforms ([media references](../docs/operations.md#media-references)):

```sh
just e2e-deploy-audio CONTEXT NS redis "$IMG"                              # (M)
just e2e-gcs-create PROJECT NAME                                         # (M) optional: GCS bucket, service account
just e2e-test-audio CONTEXT NS --gcs-project PROJECT --gcs-name NAME       # without the flags: no GCS scenario
just e2e-gcs-delete PROJECT NAME                                         # (M)
```

`media` and `media-rejected` need no GCS access: they transcribe a stored and an inline recording,
and check the lines and batches the gateway must refuse. `media-gcs` transcribes a real signed
URL. It signs with your gcloud login, as a service account that can only read the bucket. After the
scenarios `e2e-test` fails if any pod logged the signature of a URL it used. The recording is
public domain, downloaded by checksum. The difftest SDK suite is skipped: it needs a chat model.

### OpenShift

`--openshift` on `deploy` drops the fixed UIDs of the manifests and the chart, which the
restricted security context refuses. `--gateway-arch ARCH` pins the gateway pods to nodes of the
image's architecture. On a cluster with no pull secret to copy, create `quay-wseaton-pull` in the
namespace before deploying.

### Switching variants

Deploying either variant removes the other's pieces; `e2e-teardown` removes both. `e2e-test`
with `--variant gateway` first checks that vLLM has no Service and the pool fails closed, then
port-forwards Jaeger, the endpoint picker metrics, the gateway and llm-d-async metrics on the
four ports after `--local-port`, and runs the gateway scenarios before the base ones;
`--scenario NAME` (repeatable) runs only those. Every local port must be free: `e2e-test`
refuses one that already answers. fairness, priority, ttl-retry and ttl-expire size their
batches from the pool's throughput, which the test measures once per line length (64 and 128
tokens) with 64 concurrent interactive requests on the idle pool, so they need no retuning for
faster or slower hardware. fairness also keeps its two batches within llm-d-async's
`--concurrency` (`--async-concurrency`, default 256 as in the manifests), so every line waits in
the endpoint picker where fairness applies. The report records each scenario's measurements (throughput, batch
sizes, queue peaks, waits, latencies, span counts) and the tolerance of every timing-dependent
check. `e2e-test`
writes `target/e2e/report.json` (per scenario: wall time, request counts, HTTP status and error
code counts, token totals). Against any gateway URL:

```sh
export E2E_PROXY_TOKEN="$(kubectl -n NS get secret e2e-proxy-token -o jsonpath='{.data.token}' | base64 --decode)"
cd deploy/e2e/acceptance && uv run python acceptance.py --base-url http://127.0.0.1:18000 --report r.json
cd difftest/sdk && DIFFTEST_SDK_TARGETS=rust=http://127.0.0.1:18000 DIFFTEST_SDK_TENANT_HEADER=x-tenant-id \
  DIFFTEST_SDK_PROXY_TOKEN="$E2E_PROXY_TOKEN" uv run pytest -k "not test_batch_runs_to_completion"
```

The SDK test left out compares completions with the recorded fixtures, which a real model does
not reproduce. The e2e vLLM serves the model as `difftest-model` too, so the rest run unchanged.
