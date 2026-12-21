# Flow Control Setup for Batch and Interactive Inference

This guide describes how to configure llm-d Router flow control and Batch Gateway to efficiently support both interactive (online) and batch (offline) inference workloads on shared infrastructure.

## Goal

- Interactive inference requests get low-latency, high-priority treatment.
- Batch inference requests fill remaining capacity when the backend is underutilized.
- When backend saturation increases due to interactive traffic, batch request dispatch automatically decreases.
- When backend saturation decreases, batch request dispatch automatically increases.

## How Flow Control Works

llm-d Router's flow control is a sharded queuing and dispatch engine that sits between the EPP and model servers. When the `flowControl` feature gate is enabled, all inference requests pass through a three-tier dispatch hierarchy:

1. **Priority Band Selection** -- Requests are assigned to priority bands by numerical level. Higher-priority bands are dispatched first; lower bands are served only when higher bands are empty.
2. **Fairness Policy** -- Within a priority band, a fairness policy selects which flow (logical grouping of requests) to serve next. Options are `round-robin` (prevents starvation) or `global-strict` (maximizes throughput).
3. **Ordering Policy** -- Within a selected flow, an ordering policy picks the next request. Options are `FCFS`, `EDF` (earliest-deadline-first), or `SLO-deadline` (orders by `ReceivedTimestamp + x-llm-d-slo-ttft-ms`).

A **saturation detector** monitors backend load and applies head-of-line blocking when saturation reaches 1.0 -- pausing all dispatch until capacity becomes available. Higher-priority bands resume first.

For full details, see the [llm-d Router flow-control guide](https://github.com/llm-d/llm-d-router/blob/main/pkg/epp/flowcontrol/README.md) and [flow-control architecture](https://github.com/llm-d/llm-d-router/blob/main/docs/architecture.md#flowcontrol).

## Recommended Flow Control Configuration

### Priority Band Design

|Band|Priority|Workload|Fairness|Ordering|Rationale|
|------|--------|----------------------|-------------|------------|-----------------------------------------------|
|Interactive|100|Interactive requests|round-robin|fcfs|Low latency, fair across tenants|
|Batch|-1|Batch requests|global-strict|slo-deadline|Sheddable; maximizes throughput, dispatches by SLO urgency|

**Why this works:** When the backend is not saturated, both bands dispatch freely. When saturation reaches 1.0 and head-of-line blocking activates, the priority hierarchy ensures interactive requests (priority 100) are dispatched before batch requests (priority -1). Because batch requests have negative priority, they are **sheddable** — the Router EPP rejects them immediately at admission when the system is saturated, instead of queuing them. Batch dispatch resumes as soon as saturation drops. Interactive requests without an `InferenceObjective` header default to priority 0 and are still protected, since they outrank the -1 batch band. If batch requests are queued but saturation persists, they are evicted when their TTL expires.

**Why sheddable (negative priority) for batch:** With non-negative priority, batch requests would queue inside the Router EPP during saturation — consuming queue memory and likely getting evicted by TTL anyway. Shedding rejects them early and lets the batch processor handle backoff, which it's already designed to do. The processor sends a fresh `x-llm-d-slo-ttft-ms` on each retry, so retried requests are re-prioritized correctly by SLO urgency when they're eventually admitted.

**SLO-deadline ordering for batch:** The batch band uses `slo-deadline-ordering-policy`, which orders requests by their SLO deadline (`ReceivedTimestamp + x-llm-d-slo-ttft-ms`), ensuring inference requests of jobs closer to their completion deadline are dispatched first. See the [Router SLO Deadline Ordering Policy](https://github.com/llm-d/llm-d-router/blob/main/pkg/epp/framework/plugins/flowcontrol/ordering/slodeadline/README.md).

**FCFS ordering for interactive:** Interactive requests typically don't carry `x-llm-d-slo-ttft-ms` headers, so `slo-deadline-ordering-policy` would assign them all a far-future deadline — effectively degrading to FCFS with extra overhead. FCFS also provides predictable arrival-order dispatch. If interactive clients do send SLO headers (e.g., latency-sensitive API tiers), consider switching the interactive band to `slo-deadline` as well.

### EndpointPickerConfig

`llm-d.ai/v1` is only available on llm-d-router main until the 1.0.0 release.

```yaml
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
featureGates:
  - "flowControl"

# schedulingProfiles is omitted — llm-d Router auto-populates a default profile.

plugins:
  - type: round-robin-fairness-policy
  - type: global-strict-fairness-policy
  - type: slo-deadline-ordering-policy
  - type: utilization-detector
    parameters:
      # Max pending queue depth per model server before saturation is triggered.
      queueDepthThreshold: 5
      # Max KV-cache utilization (0-1.0) before saturation is triggered.
      kvCacheUtilThreshold: 0.8

flowControl:
  # Global queue capacity across all bands and shards.
  # Size according to expected peak concurrent requests.
  maxBytes: 4294967296  # 4Gi

  # Fallback TTL for requests that don't specify x-llm-d-slo-ttft-ms.
  # Interactive requests without SLO headers expire after 30 seconds.
  defaultRequestTTL: 30s

  priorityBands:
    # --- Interactive band: high priority, fair ---
    - priority: 100
      maxBytes: 1073741824  # 1Gi
      fairnessPolicyRef: round-robin-fairness-policy
      orderingPolicyRef: fcfs-ordering-policy

    # --- Batch band: sheddable, throughput-optimized ---
    - priority: -1
      maxBytes: 3221225472  # 3Gi
      fairnessPolicyRef: global-strict-fairness-policy
      orderingPolicyRef: slo-deadline-ordering-policy

  # Template for any priority values not explicitly listed above.
  defaultPriorityBand:
    maxBytes: 536870912  # 512Mi
    fairnessPolicyRef: global-strict-fairness-policy
    orderingPolicyRef: fcfs-ordering-policy

  saturationDetector:
    pluginRef: utilization-detector
```

### How Requests Get Assigned to Bands

Flow control assigns requests to priority bands based on the `InferenceObjective` Kubernetes CRD referenced by each request. The request carries the CRD name in the `x-llm-d-inference-objective` header, and the Router EPP looks up the corresponding `InferenceObjective` resource to determine the priority band.

**Setup:**

1. Create `InferenceObjective` CRDs for each workload class. The CRD (`llm-d.ai_inferenceobjectives.yaml`) comes from llm-d-router, not GAIE:

```yaml
apiVersion: llm-d.ai/v1
kind: InferenceObjective
metadata:
  name: interactive-default
spec:
  priority: 100
  poolRefs:
    - group: inference.networking.k8s.io
      name: <your-inference-pool>

---
apiVersion: llm-d.ai/v1
kind: InferenceObjective
metadata:
  name: batch-sheddable
spec:
  priority: -1
  poolRefs:
    - group: inference.networking.k8s.io
      name: <your-inference-pool>
```

2. Configure Batch Gateway to reference the batch objective (see [Recommended Batch Gateway Configuration](#recommended-batch-gateway-configuration) below).

3. Interactive workloads can optionally send `x-llm-d-inference-objective: interactive-default` to get priority 100. Without this header, requests default to priority 0, which still outranks the batch band (priority -1).

## Recommended Batch Gateway Configuration

### Headers Sent

Batch Gateway sets the following flow-control headers on each inference request:

- **`x-llm-d-slo-ttft-ms`**: Remaining milliseconds until the batch job's SLO deadline. The Router EPP's `slo-deadline-ordering-policy` reads this header to order batch requests by urgency within the batch priority band.
- **`x-llm-d-inference-objective`**: Name of the `InferenceObjective` CRD that determines the priority band. Only sent when `inference_objective` is configured on the gateway (see below).
- **`x-llm-d-inference-fairness-id`**: Tenant identifier for per-tenant fairness within a priority band. Set to the job's tenant ID when `send_fairness_header` (`processor.config.sendFairnessHeader` in the chart) is enabled and the tenant ID is non-empty; off by default. The Router EPP uses this header to group requests into separate flows so that a `round-robin` fairness policy can schedule them fairly.

**Note:** The recommended batch band configuration above uses `global-strict` fairness, which ignores flow boundaries and maximizes throughput. The fairness header only has effect if operators switch the batch band's fairness policy to `round-robin`.

**Header names:** the Endpoint Picker treats `x-llm-d-slo-ttft-ms` and `x-llm-d-inference-objective` as the current names and reads the older `x-slo-ttft-ms` and `x-gateway-inference-objective` only as deprecated aliases. The Processor sends both names with the same value, so routers older than v0.10.0 keep working. The aliases will be removed in a later release. For fairness, the Processor sends only `x-llm-d-inference-fairness-id` (not the deprecated `x-gateway-inference-fairness-id` alias).

### Recommended Processor Settings

The following `batch-processor` configuration settings interact with flow control:

```yaml
# Batch Processor queue settings
async_dispatch:
  models:
    model-a:
      inference_pool_name: pool-a
      inference_objective: batch-sheddable
    model-b:
      inference_pool_name: pool-b
      inference_objective: batch-sheddable

# Recovery work concurrency
concurrency:
  recovery: 5              # Max concurrent job recoveries during startup
```

#### InferenceObjective Configuration

The `inference_objective` setting controls which `InferenceObjective` CRD name is sent in the `x-llm-d-inference-objective` header. Set it on each `async_dispatch.models.<model>` entry. When empty, the header is not sent.

**Single-pool example** (all models share one InferencePool):

```yaml
async_dispatch:
  models:
    model-a:
      inference_pool_name: pool-a
      inference_objective: batch-sheddable
```

**Multi-pool example** (each model has its own InferencePool):

```yaml
async_dispatch:
  models:
    model-a:
      inference_pool_name: pool-a
      inference_objective: batch-sheddable-a
    model-b:
      inference_pool_name: pool-b
      inference_objective: batch-sheddable-b
```

**Mixed example** (most models share one pool, one model has its own):

```yaml
async_dispatch:
  models:
    "model-a":
      inference_pool_name: pool-a
      inference_objective: "batch-sheddable"
    "model-b":
      inference_pool_name: pool-b
      inference_objective: "batch-sheddable"
    "model-c":
      inference_pool_name: pool-c
      inference_objective: "batch-sheddable-c"
```

#### Key Considerations

- **Async dispatch budget**: llm-d-async controls how many requests each pool sends to the inference gateway.
- **InferenceObjective**: Router EPP flow control assigns the batch priority and fairness policy.
- **SLO headers**: Batch Gateway forwards the remaining SLO time so the Router can order queued requests.

#### Helm Values

Single-pool deployment:

```yaml
processor:
  config:
    asyncDispatch:
      models:
        model-a:
          inferencePoolName: pool-a
          inferenceObjective: batch-sheddable
```

Multi-pool deployment (per-model InferenceObjective):

```yaml
processor:
  config:
    asyncDispatch:
      models:
        model-a:
          inferencePoolName: pool-a
          inferenceObjective: "batch-sheddable-a"
        model-b:
          inferencePoolName: pool-b
          inferenceObjective: "batch-sheddable-b"
```

## How the System Behaves Under Load

### Scenario 1: Backend Idle (No Interactive Traffic)

1. Saturation detector reports low utilization.
2. Flow control dispatches from the interactive band (empty) then the batch band.
3. Batch requests flow at the async dispatch budget.
4. Batch jobs make maximum progress toward their SLO deadlines.

### Scenario 2: Interactive Traffic Arrives

1. Interactive requests enter the priority-100 band.
2. Flow control dispatches interactive requests first (strict priority).
3. Saturation detector detects increasing backend utilization.
4. When saturation reaches 1.0, head-of-line blocking pauses ALL dispatch (both bands).
5. As requests complete and saturation drops below 1.0, dispatch resumes.
6. Interactive band is served first again; batch band gets remaining capacity.

### Scenario 3: Interactive Traffic Surge (Full Saturation)

1. Backend is fully saturated by interactive traffic.
2. Flow control's head-of-line blocking pauses all dispatch.
3. New batch requests are shed at admission (rejected immediately) due to negative priority.
4. Batch Gateway receives rejection errors and retries with exponential backoff.
5. Any batch requests already queued before saturation hit are evicted if their TTL expires.
6. When interactive traffic subsides and saturation drops, batch dispatch resumes.

### Scenario 4: Batch Job Near SLO Deadline

1. Batch Gateway sends requests with decreasing `x-llm-d-slo-ttft-ms` values as the deadline approaches.
2. SLO-deadline ordering policy promotes these requests to the front of the batch queue.
3. These urgent batch requests are dispatched ahead of newer batch requests with more remaining time.
4. If the SLO deadline passes before dispatch, the processor checks the deadline and skips the request without sending it to the backend.

## Monitoring

Key metrics to watch when running batch and interactive workloads together:

| Metric | Source | What to Watch |
|--------|--------|---------------|
| `llm_d_epp_flow_control_pool_saturation` | llm-d Router | Should hover below 1.0 during mixed workloads |
| `llm_d_epp_flow_control_queue_size` | llm-d Router | Batch band queue growing = saturation approaching; at 1.0, new batch requests are shed instead of queued |
| `llm_d_epp_flow_control_request_queue_duration_seconds` | llm-d Router | High queue time in batch band = sustained saturation |
| Request evictions (TTL) | llm-d Router flow control | Batch evictions = SLO deadlines being missed |
| 503/429 response rate | Batch Gateway metrics | High 503 (queue TTL) or 429 (band capacity) rate = flow control is shedding batch |
| Batch job completion rate | Batch Gateway metrics | Should meet SLO deadlines under normal load |

> **Metric naming:** Router v0.8.0 and earlier used the legacy
> `inference_extension_*` names. Router v0.9.0-v0.10.x also emits the current signals under
> `llm_d_epp_flow_control_pool_saturation`,
> `llm_d_epp_flow_control_queue_size`, and
> `llm_d_epp_flow_control_request_queue_duration_seconds`. Router v0.11.0+
> emits only the `llm_d_epp_*` names.

## Summary

The combination of llm-d Router flow control and Batch Gateway provides automatic, infrastructure-level workload balancing:

- **llm-d Router flow control** handles admission, queuing, and dispatch ordering based on priority and SLO deadlines.
- **Batch Gateway** communicates priority via `x-llm-d-inference-objective`, urgency via `x-llm-d-slo-ttft-ms`, and handles backpressure via retries.
- **Priority bands** ensure interactive traffic always takes precedence.
- **SLO-deadline ordering** ensures the most urgent batch requests are served first within the batch band.
- **Saturation detection** automatically throttles all dispatch when the backend is overloaded.

The system is self-regulating: batch throughput scales up and down with available backend capacity.
