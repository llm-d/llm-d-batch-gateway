# E2E Tests

End-to-end tests for the batch-gateway. They run against a live deployment and cover the `/v1/files` and `/v1/batches` REST APIs.

## Prerequisites

- `kubectl`, `helm`, `kind`, Docker or Podman
- Go 1.27.4+
- The vllm-vcr image (`ghcr.io/neuralmagic/vllm-vcr`, multi-arch: linux/amd64
  and linux/arm64). To test an unreleased vllm-vcr build it locally
  (`docker build --load -t ghcr.io/neuralmagic/vllm-vcr:dev .`) and set
  `VLLM_SIM_IMAGE=ghcr.io/neuralmagic/vllm-vcr:dev`; `make dev-deploy` loads a
  local image into kind.

## 1. Deploy the server

```bash
make dev-deploy
```

This script:
1. Creates a kind cluster if none is reachable (`KIND_CLUSTER_NAME`)
2. Builds and loads the apiserver and processor container images
3. Installs Redis via Helm
4. Installs PostgreSQL via Helm
5. Deploys [vllm-vcr](https://github.com/neuralmagic/vllm-vcr) (the real vLLM Rust frontend over a simulated engine) as the inference backend, one instance per model, each with a control API on port 8001
6. Deploys batch-gateway via Helm
7. Creates NodePort services mapping to `https://localhost:8000` (apiserver) and `http://localhost:8081` (apiserver observability)
8. Creates a processor observability service that `make test-e2e` reaches via a temporary local `kubectl port-forward`

**Environment variables**

| Variable              | Default                                    | Description                                        |
|-----------------------|--------------------------------------------|--------------------------------------------------- |
| `KIND_CLUSTER_NAME`   | `batch-gateway-dev`                        | Kind cluster name (created if needed)              |
| `HELM_RELEASE`        | `batch-gateway`                            | Helm release name                                  |
| `NAMESPACE`           | `default`                                  | Kubernetes namespace                               |
| `IMAGE_TAG`           | `0.0.1`                                    | Image tag to build and deploy                      |
| `SKIP_BUILD`          | `false`                                    | Pull images from GHCR instead of building locally  |
| `LOCAL_PORT`          | `8000`                                     | Local port for the apiserver                       |
| `LOG_VERBOSITY`       | `5`                                        | klog verbosity for apiserver and processor         |
| `POSTGRESQL_RELEASE`  | `postgresql`                               | Helm release name for PostgreSQL                   |
| `POSTGRESQL_PASSWORD` | `postgres`                                 | PostgreSQL admin password                          |
| `INFERENCE_API_KEY`   | `dummy-api-key`                            | API key written to the app secret                  |
| `S3_SECRET_ACCESS_KEY`| `s3secret`                                 | S3 secret access key written to the app secret     |
| `APP_SECRET_NAME`     | `<HELM_RELEASE>-secrets`                   | Name of the Kubernetes secret created by the script|
| `FILES_PVC_NAME`      | `<HELM_RELEASE>-files`                     | Name of the PVC created for file storage           |
| `VLLM_SIM_NAME`       | `vllm-sim`                                 | Name of the vLLM simulator deployment              |
| `VLLM_SIM_MODEL`      | `sim-model`                                | Model name served by the simulator                 |
| `VLLM_SIM_IMAGE`      | `ghcr.io/neuralmagic/vllm-vcr:0.2.2-vllm0.27` | vllm-vcr image                                  |
| `VLLM_SIM_HF_MODEL`   | `Qwen/Qwen2.5-0.5B-Instruct`               | Hugging Face id the frontend loads the tokenizer from |
| `VLLM_SIM_CONTROL_PORT` | `8001`                                   | vllm-vcr control API port (latency, failure injection, request counters) |

> **Note:** SeaweedFS replaced MinIO as the S3-compatible store (exposed on `localhost:9002`). This is a hard switch with no migration: the `MINIO_*` variables are no longer read, the default credentials changed from `minioadmin` to `s3admin`/`s3secret`, and `make dev-clean` no longer removes an existing `minio` Deployment/Service. On a cluster deployed before the switch, recreate the kind cluster or delete the `minio` resources manually.

Example with overrides:

```bash
NAMESPACE=dev LOCAL_PORT=9000 LOG_VERBOSITY=4 make dev-deploy
```

## 2. Run the tests

```bash
make test-e2e
```

**Environment variables**

| Variable                  | Default                          | Description                                                |
|---------------------------|----------------------------------|------------------------------------------------------------|
| `TEST_APISERVER_URL`      | `https://localhost:8000`         | Base URL of the running API server (TLS)                   |
| `TEST_APISERVER_OBS_URL`  | `http://localhost:8081`          | Apiserver observability endpoint (health, metrics)         |
| `TEST_PROCESSOR_OBS_URL`  | auto-resolved by the e2e test helpers | Processor observability endpoint (health, metrics)   |
| `TEST_JAEGER_URL`         | `http://localhost:16686`         | Jaeger query endpoint for trace verification               |
| `TEST_TENANT_HEADER`      | `X-MaaS-Username`               | HTTP header used to identify the tenant                    |
| `TEST_TENANT_ID`          | `default`                        | Tenant ID sent in the tenant header                        |
| `TEST_NAMESPACE`          | `default`                        | Kubernetes namespace of the deployment                     |
| `TEST_HELM_RELEASE`       | `batch-gateway`                  | Helm release name (used for label selectors, rollouts)     |
| `TEST_POSTGRESQL_RELEASE` | `postgresql`                     | Helm release name for PostgreSQL (used by GC tests)        |
| `TEST_MODEL`              | `sim-model`                      | Primary model name for batch input                         |
| `TEST_MODEL_B`            | `sim-model-b`                    | Secondary model name for multi-model tests                 |
| `TEST_SIM_SERVICE`        | `vllm-sim`                       | K8s service name of the primary model's simulator          |
| `TEST_SIM_SERVICE_B`      | `vllm-sim-b`                     | K8s service name of the secondary model's simulator        |
| `TEST_SIM_CONTROL_PORT`   | `8001`                           | vllm-vcr control API port on the simulator services        |
| `TEST_DISPATCHER_RELEASE` | `dispatcher`                     | Helm release of the Async dispatcher that `TestDispatcher` uses (builds its default pod selector). `TestDispatcherSQL` always uses the `dispatcher-sql` release |
| `TEST_DISPATCHER_POD_SELECTOR` | `app.kubernetes.io/instance=<release>,app.kubernetes.io/name=llm-d-async`, where `<release>` is `$TEST_DISPATCHER_RELEASE` for `TestDispatcher` and `dispatcher-sql` for `TestDispatcherSQL` | Label selector for the Async pods `BatchAPIHardKillRecovery` force-deletes. When set, it replaces the selector of both variants, so set it only for a run that selects one of them |
| `TEST_DISPATCHER_IMAGE`   | image from the selected dispatcher pod | Optional exact image override for `BatchAPIHardKillRecovery`; must be `image@sha256:<64 hex>` |
| `TEST_DISPATCHER_RECLAIM_TIMEOUT` | `30s`                  | Positive Go duration `BatchAPIHardKillRecovery` waits for the replacement Async pod to reclaim the killed pod's claims; must exceed Async's `claim_lease_ttl_seconds` plus `claim_reclaim_interval_ms` (Redis) or `lease_ttl_seconds` (SQL) |
| `TEST_CHART_PATH`         | `../../charts/batch-gateway`     | Path to the Helm chart (used by HelmUpgrade tests)         |
| `TEST_UPGRADE_FROM_VERSION` | unset                          | Released version the deployment was installed from; `TestUpgrade` is skipped when unset |
| `TEST_UPGRADE_TO_IMAGE_TAG` | `0.0.1`                        | Tag of the locally built images `TestUpgrade` upgrades to (dev-deploy's `IMAGE_TAG`) |

Example with overrides:

```bash
TEST_APISERVER_URL=https://localhost:9000 TEST_TENANT_ID=my-tenant make test-e2e
```

If you run `go test` directly instead of `make test-e2e`, the test helpers will auto-resolve the processor observability endpoint. You can still override it explicitly if needed:

```bash
TEST_PROCESSOR_OBS_URL=http://127.0.0.1:19090 \
go test -v ./test/e2e/...
```

### Async dispatcher tests

Deploy the composed Batch Gateway and llm-d Async path, then run the dispatcher suite:

```bash
ENABLE_DISPATCHER=true make dev-deploy
ENABLE_DISPATCHER=true make test-e2e TEST_RUN=TestDispatcher
```

The harness uses the llm-d Async `main` image and the chart published from `main` as `v0`. Before any cluster work, it resolves the image tag to a SHA-256 digest and deploys that immutable artifact to every dispatcher release. The hard-kill test reads the selected pod's image when `TEST_DISPATCHER_IMAGE` is unset, requires a digest-pinned reference, and checks that the replacement runs the same runtime image as the original pod. Set `DISPATCHER_IMAGE=registry/image:tag@sha256:<digest>` to reproduce a particular image; `DISPATCHER_CHART_VERSION` can pin a chart version. `DISPATCHER_VERSION` is no longer used. Local `DISPATCHER_SOURCE` builds remain preloaded into Kind with `imagePullPolicy: Never`; the hard-kill test still requires a registry-pinned image and will reject a `dev-local` build. The `main` image and `v0` chart tags move independently, so release branches should pin the async image and chart used by that release.

`TestDispatcher/BatchAPIHardKillRecovery` covers the composed Kubernetes path from the Files and Batch APIs through the Batch Processor, Async, inference, the Processor's replica-specific result queue, and durable output/error files. It complements llm-d Async PR #412's in-process/miniredis component coverage by force-deleting the sole Async pod only after every request is durably claimed, then verifying lease takeover, terminal counts, files, and externally visible deduplication.

`TestDispatcher/QuotaPerTenant` covers per-tenant quotas end to end. The processor runs with `tenantMetadataKey: userid`, so each async request carries the job tenant, and the `sim-model-quota` queue (`sim-pool-quota`) has a `redis-quota` gate that admits one request per tenant every 10 seconds. Two tenants each submit three requests; the test checks that each tenant gets its own `quota:userid:<tenant>` key while the batches run and that neither batch finishes in under two windows.

`TestDispatcherSQL/BatchAPIHardKillRecovery` runs the same scenario on llm-d Async's SQL transport. `DISPATCHER_TRANSPORT=sql` moves the processor to the SQL transport on the gateway's PostgreSQL and adds the `dispatcher-sql` release (`test/e2e/dispatcher/helm-values-sql.yaml`). Only the composed `make dev-deploy` supports it: `scripts/dev-deploy-dispatcher.sh` rejects `DISPATCHER_TRANSPORT=sql`, and `make dev-clean` removes the `dispatcher-sql` release.

```bash
ENABLE_DISPATCHER=true DISPATCHER_TRANSPORT=sql make dev-deploy
make test-e2e TEST_RUN=TestDispatcherSQL/BatchAPIHardKillRecovery
```

Only the Async pod is force-deleted; the Processor stays up, so this does not depend on Processor-crash result recovery (#755). The test reads `async_requests` and `async_partitions` to show that the deleted pod's dispatcher held both requests at its partitions' current epoch under a live lease. After `lease_ttl_seconds`, the replacement pod leases those partitions at a higher epoch and dispatches each request again with a new attempt and the same `request_token`, so this is redelivery, not re-submission by the Processor. The schema keys a submission by `(id, request_token)`, so the test fails on a changed token or on a second row for one ID; it does not log tokens. The batch must then complete with no failures, one output record per `custom_id`, no error file, and empty request and result tables. A unique record shows that no duplicate reached the user, not that the model server ran each request once. `TestDispatcher` skips on this deployment because its subtests drive Redis keys.

Run only this subtest on a SQL deployment: the rest of the suite is not checked against the SQL transport. CI runs it in its own leg, deployed with `DISPATCHER_TRANSPORT=sql`, and requires the subtest's `--- PASS:` line, because `go test` also exits 0 when the test skips or `-run` matches nothing.

`TestDispatcherMedia` covers the multipart media endpoints. It needs an llm-d Async with the `s3_multipart` transform (llm-d/llm-d-async#548). Its fixtures remain opt-in for local dev; CI turns them on in the dispatcher leg:

```bash
ENABLE_DISPATCHER=true ENABLE_DISPATCHER_MEDIA=true make dev-deploy
ENABLE_DISPATCHER=true ENABLE_DISPATCHER_MEDIA=true make test-e2e TEST_RUN=TestDispatcherMedia
```

A test runs whenever the deployed processor provides the feature, so exporting the variable is optional locally. It is what makes the run strict: with the variable set, a processor that does not provide the feature fails the test instead of skipping it, which is how CI keeps a leg from passing without running its tests. For that reason the same variables must reach `make test-e2e`, not only `make dev-deploy`.

All four releases use `DISPATCHER_IMAGE`. `DISPATCHER_SOURCE=~/src/llm-d-async` instead builds a local image for every release; it takes precedence over `DISPATCHER_IMAGE`. A custom image must include #548 for the media test to pass.

This adds the `media-echo` test backend (`test/e2e/mediaecho`), the `dispatcher-media` release with the transform (`test/e2e/dispatcher/helm-values-media.yaml`), and the media endpoints and `media-model` route (`test/e2e/dispatcher/processor-media-values.yaml`). The test uploads audio and an image through the Files API, refers to them as `s3://` references, and checks the SHA-256 that media-echo reports for every input it received, including an image it downloads through a presigned URL. It also checks that a reference to another tenant's upload fails the batch at ingestion. The test runs when the deployed processor allows the media endpoints and skips otherwise; with `ENABLE_DISPATCHER_MEDIA=true` set it fails rather than skips when the endpoints are missing.

The `v0` chart exposes Async's canonical `ap.transport` and `ap.transportConfig` values, including the claim lease and reclaim intervals used by the test. Production durability additionally requires persistent Redis through AOF and/or replication. Roll out claim-aware Async replicas before relying on hard-kill recovery; an older replica can still destructively dequeue work during a mixed-version rollout.

Since chart v0.8.0, the dispatcher Deployment and its immutable selector have been named `llm-d-async` instead of `async-processor`. A clean E2E deployment needs no migration, but an existing local cluster previously deployed with chart 0.7.4 must remove the three old test releases before redeploying: `helm uninstall dispatcher dispatcher-scrape dispatcher-prom --namespace default`.

### Cross-version upgrade test

`TestUpgrade` upgrades a release of a previous version to this checkout's chart and images while batches are running, then rolls it back. It checks that every batch accepted before or during each rollout completes with all of its requests.

```bash
UPGRADE_FROM_VERSION=1.1.0 make dev-deploy
TEST_UPGRADE_FROM_VERSION=1.1.0 make test-e2e TEST_RUN=TestUpgrade
```

With `UPGRADE_FROM_VERSION` set, `dev-deploy` installs that released chart from `oci://ghcr.io/llm-d/charts/batch-gateway` with the release's images (`v<version>`, pulled from GHCR) instead of the local chart. It still builds and loads the local images, which the test upgrades to. The test fails when the installed release is not that chart version, and it is skipped when `TEST_UPGRADE_FROM_VERSION` is unset. The deployment runs the previous release before and after the test, so use it for this test only.

CI runs the test in its own leg of `.github/workflows/ci-integration-tests.yml`, starting from the version in the job's `PREVIOUS_RELEASE`. Set `PREVIOUS_RELEASE` to the new version after each release.

### Tests that need an EPP

The EPP-dependent tests (`FlowControl/GIE/TTLShedding`,
`FlowControl/GIE/PriorityBandInteraction`, `AIMD/TTLSheddingAndIsolation`, and
`AIMD/Recovery`) skip unless the cluster was deployed with
`ENABLE_GIE=true` (legacy flag name). The TTL-shedding tests exercise the EPP
evicting batch traffic after a queue TTL, and the processor records those requests as
non-retryable `batch_expired` errors. These tests saturate a model by choking
its vllm-vcr engine through the control API
(`PATCH http://vllm-sim-b:8001/config`) while keeping non-sheddable interactive
traffic aimed at the same EPP, so batch requests are the ones shed; the engine
is released the same way.

`AIMD/Recovery` uses the vllm-vcr control API to inject real model-server `5xx`
failures, disables injection, and asserts that the AIMD concurrency limit
recovers. Nothing in the deployment fakes a gateway-level backpressure status.

The `GIE` segment in the test names is retained for compatibility; the current
deployment path uses the llm-d Router EPP.

## 3. Cleanup

```bash
helm uninstall batch-gateway -n default
helm uninstall redis -n default
helm uninstall postgresql -n default
kubectl delete deployment,svc vllm-sim -n default
kubectl delete secret batch-gateway-secrets -n default
kubectl delete pvc batch-gateway-files -n default

# If using a kind cluster:
kind delete cluster --name batch-gateway-dev
```
