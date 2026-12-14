# Rust batch-serving deployment guides

These operator guides follow the llm-d guide sequence: overview, topology,
prerequisites, deploy, verify, and cleanup. They reuse this repository's Rust
Helm chart and filters. They are experimental recipes for cluster evaluation;
the manifests can be rendered locally, but these new deployment paths have not
yet been validated on a real cluster.

| API deployment | Choose it when | Inference processing |
| --- | --- | --- |
| [Direct HTTP dispatch](direct/README.md) | You want batch processing without EPP or an inference broker | Rust worker and GC, direct OpenAI-compatible HTTP endpoint |
| [Standalone batch gateway](batch-serving/README.md) | You want the Files and Batch APIs in a separate service | Rust worker and GC, llm-d-async, existing llm-d endpoint |
| [Praxis](praxis/README.md) | You want those APIs embedded in a Praxis process | Same backend; Praxis replaces only the API role |
| [Envoy](envoy/README.md) | You want those APIs in an Envoy Dynamic Module | Same backend; Envoy replaces only the API role |

Start with the standalone guide. For either embedded path, keep its worker, GC,
transport, database, byte store and sealing keys, then replace the API deployment.
The examples use a separate ClusterIP service for the embedded API; they do not
modify the llm-d inference gateway's proxy image or filter chain.

The reference configuration is Kubernetes, Postgres 13 or newer, S3-compatible
object storage, standalone Redis/Valkey, llm-d-async v1.1.0, and an existing
OpenAI-compatible llm-d inference endpoint. The batch layer needs no GPUs;
accelerator and model-server requirements belong to the serving guide you use.
The smoke test takes the endpoint's served model name in `MODEL`.

## Relationship to llm-d

The section structure follows the [llm-d guides policy](https://github.com/llm-d/llm-d/blob/b47cd4652ad74b44184abc66682cd346ee5fffcf/guides/GUIDES-POLICY.md).
The topology layers onto the [optimized baseline](https://github.com/llm-d/llm-d/tree/main/guides/optimized-baseline)
and complements the [upstream batch-serving guide](https://github.com/llm-d/llm-d/tree/main/guides/batch-serving).
These are local operations guides, not a claim of an upstream validation tier.
Image and chart versions come from this checkout and the build helpers it pins.

## Files used by the guides

- `batch-serving/values.yaml`: chart configuration; copy and edit before installation.
- `batch-serving/llm-d-async.yaml`: the matching Redis processor; edit its inference endpoint.
- `render-embedded.py`: translates the installed chart's computed values into
  a Praxis or Envoy ConfigMap, Deployment and Service. It reads no credentials
  and performs no cluster operations. It supports the secret-file setup in
  these guides, not every possible chart customization.
- `smoke.sh`: uploads two lines, creates a batch, waits for completion and checks
  the downloaded responses through whichever API is selected.

For a self-contained GPU test stack, including database and storage provisioning,
use the existing [cluster E2E runner](../README.md#end-to-end-on-a-gpu-cluster).
That stack currently requests two GPUs for Qwen/Qwen2.5-32B-Instruct. It is separate
from these guides, which reuse an existing inference deployment and provisioned
backends.

[Praxis batch quotas](praxis-quota/README.md) connects policy identity, durable reservations,
worker usage settlement, network isolation and recovery.
