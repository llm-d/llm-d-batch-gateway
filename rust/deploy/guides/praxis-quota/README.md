# Batch token quotas with Praxis policy

For a Go downgrade, explicitly disable budget enforcement using the
[Go/Rust migration runbook](../../../docs/runbooks/go-rollback.md). Prior charges and Go-period
usage survive the return to Rust. Schema migration 6 requires stopping older Rust adapters
before upgrading, because their quota readers do not include retained history.


This guide connects the Praxis Policy Engine's authenticated identity to a separate,
durable batch token budget. It builds on the [Praxis deployment guide](../praxis/README.md).
The budget is held in PostgreSQL and survives gateway restarts, worker takeovers and repeated
status polling. It does not share Limitador counters with synchronous inference.

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Praxis policy
    participant A as Batch adapter
    participant D as PostgreSQL
    participant W as Batch worker
    participant I as llm-d-async / inference
    C->>P: POST /v1/batches + JWT
    P->>P: Verify identity and authorize HTTP request
    P->>A: AuthenticatedIdentity extension
    A->>D: Lock tenant, check budget, insert batch + reservation
    D-->>A: Commit, or roll back if over budget
    A-->>C: Batch object, or HTTP 429
    W->>D: Claim and read batch
    W->>I: Dispatch inference
    I-->>W: Canonical responses with usage
    W->>D: Commit terminal status + usage + output references
    Note over D: Trigger settles reservation exactly once
    C->>A: GET batch (optional)
    A-->>C: Stored status and usage
```

The policy engine owns authentication and authorization. The embedded Batch adapter owns
quota admission; the database settlement trigger follows the worker's terminal write.
There is no callback to Praxis and no background polling dependency. The existing
`quota/limitador` policy plugin and `token_rate_limit` filter do not supply this batch ledger.
Do not attach those request-lifetime token charges to Batch creation or status polls as an
additional attempt to settle this budget.

## Budget semantics

The [budget overlay](budget.json) gives each trusted tenant a rolling 24-hour budget of
1 billion tokens and reserves 100 million tokens per accepted batch. For sizing, 50,000
requests averaging 2,000 total tokens each consume 100 million tokens. An otherwise unused
budget admits ten such reservations. These are example limits; size the reservation for
your expected batch size and token cost, and capacity for tenant throughput. Longer contexts
or larger outputs need larger reservations. Admission rejects with an OpenAI-shaped HTTP
429 when:

```text
pending reservations + charges settled within window_seconds + new reservation > capacity
```

- A reservation commits in the same transaction as its batch. A rejected or rolled-back
  create leaves neither row. Internal retries of that transaction reuse its batch ID.
- A terminal batch with complete `usage` replaces its reservation with `usage.total_tokens`.
  The input, output, cached and reasoning detail counts remain on the Batch object.
- Missing usage retains the estimate. It is never treated as zero. A batch that never
  entered `in_progress` releases its reservation because inference was never dispatched.
- Completed, cancelled, expired and failed batches all settle. Replayed terminal writes and
  status polls do not charge again. Settlement still works with every Praxis pod stopped.
- Pending reservations do not expire at a time-window boundary. Settled charges age out of
  the rolling window measured from settlement time. PostgreSQL supplies the clock.
- Known usage above the reservation is charged in full, even above capacity, and blocks
  subsequent admissions until sufficient budget is available. Counts use exact arithmetic.

The reservation is an operator-configured estimate, not a tokenizer or an execution cap.
Concurrent admitted work can exceed the token budget if it costs more than reserved. Set
`reserved_tokens` to a conservative batch cost and bound batch size and per-request output
at the inference gateway. This does not cap physical GPU consumption, account for every
backend retry, or implement billing. See [durable usage semantics](../../../docs/metrics.md#durable-batch-token-usage).

Use the same limits on every replica serving the same batches table. A config change applies
the new capacity/window to the existing ledger; changing `reserved_tokens` affects only new
reservations. Renaming an HTTP filter does not reset accounting. Reservations are opt-in and
not backfilled: enable on a fresh deployment or drain previously admitted batches first.

## Identity and authorization

The example [policy](policy.yaml) verifies JWTs against an RS256 JWKS endpoint, requires an
authenticated subject, and strips inbound credentials and tenant headers. Replace issuer,
audience and JWKS URL before deploying. Add your organization/role/path authorization rules
to that policy. Restrict who can obtain the verified `tenant_id` claim; it must not be a
user-editable profile field.

Both Batch and Files filters receive the same `policy_identity` configuration:

```yaml
policy_identity:
  issuer: https://idp.example.com
  tenant_claim: tenant_id
batch_quota:
  capacity: 1000000000
  reserved_tokens: 100000000
  window_seconds: 86400
```

The adapter reads Praxis's `AuthenticatedIdentity` extension, not a client header, JWT body,
metadata field, or generated-text response. No identity or no configured tenant claim means
401. It never falls back to the shared proxy token or a default tenant in this mode. Omitting
`tenant_claim` partitions by authenticated subject instead. The configured `issuer` is a
stable trust-domain label; configure the policy to authenticate that same trust domain.

The stored tenant key is `<issuer-byte-length>:<issuer>:<tenant-claim>`; the subject is retained
separately for audit. Subjects in the same tenant share Files, Batches and quota. Distinct
trust domains have distinct keys. Use the identical projection on both API families and all
replicas. Switching an existing deployment from header-based tenancy changes its tenant keys;
existing files do not automatically move to the new namespace. Preserve the existing trusted
header mode for those tenants or plan an explicit ownership migration. This guide uses a
fresh policy-authenticated namespace.

## Deploy

Follow the [standalone prerequisites](../batch-serving/README.md#deploy), then build the
[Praxis image containing the batch filters](../praxis/README.md#1-build-an-image-containing-the-filters)
from this revision. The pinned Praxis standard build includes the policy engine. Stock
Praxis images lack the batch filters.

1. Stop older Rust API, adapter, worker and GC processes before upgrading to this revision
   and running the chart's migration init containers. Migration **5 (`batch_quota`)** adds
   reservations and settlement; migration **6 (`batch_quota_history`)** preserves charges
   across Go cutovers and raises the minimum compatible Rust schema to 6. Upgrade all Rust
   processes before restarting them. Current workers record exact usage when available;
   unknown usage retains its reservation.
2. Disable the chart's standalone API and close alternate unmetered API paths. Quota policy
   is configured in the Praxis adapter, so an independently exposed API without that policy
   would bypass admission. Keep worker and GC running against the same database and byte store.
3. Render the dedicated Praxis deployment using the policy and budget overlay:

```bash
# CTX, NAMESPACE, VALUES, WORK and PRAXIS_IMAGE come from the linked deployment guide.
cp rust/deploy/guides/praxis-quota/policy.yaml "$WORK/batch-policy.yaml"
cp rust/deploy/guides/praxis-quota/budget.json "$WORK/batch-budget.json"
# Edit both copies for your issuer, audience, JWKS endpoint and budget.
helm upgrade --install batch-gateway rust/deploy/chart/batch-gateway \
  --kube-context "$CTX" -n "$NAMESPACE" -f "$VALUES" \
  --set deployments.api.enabled=false --wait --timeout 10m
helm get values batch-gateway --kube-context "$CTX" -n "$NAMESPACE" \
  --all --output json > "$WORK/installed-values.json"
python3 rust/deploy/guides/render-embedded.py praxis \
  --values "$WORK/installed-values.json" --image "$PRAXIS_IMAGE" \
  --namespace "$NAMESPACE" --policy "$WORK/batch-policy.yaml" \
  --budget "$WORK/batch-budget.json" > "$WORK/praxis.json"
kubectl --context "$CTX" -n "$NAMESPACE" apply --dry-run=server -f "$WORK/praxis.json"
kubectl --context "$CTX" -n "$NAMESPACE" apply -f "$WORK/praxis.json"
kubectl --context "$CTX" -n "$NAMESPACE" rollout status deployment/batch-praxis --timeout=5m
```

The renderer mounts the policy beside the generated config, installs `policy` before both
API filters, and copies the identity/budget settings to both. Database, storage and sealing
secrets keep their existing mounts. The shared proxy-token mount is omitted in policy mode.
The ConfigMap checksum covers both configuration and policy, so changes restart the pods.
Do not put private JWT signing keys or shared authentication secrets in this ConfigMap.

Use TLS at ingress. Apply [NetworkPolicy allowlists](../../README.md#network-isolation) for
PostgreSQL, the byte store, DNS and the actual identity-provider/JWKS endpoint. The chart's
policies select worker/GC/chart API pods; the separately rendered `batch-praxis` deployment
needs its own policy selecting `app.kubernetes.io/name: batch-praxis`. Allow API ingress from
your ingress gateway. Limitador access is unnecessary for this budget. Test actual pod-to-pod
access and denied sources; port-forwarding alone does not exercise network isolation.

## Verify and recover

Use your normal OpenAI Batch client with a valid JWT as its bearer token. Upload a JSONL file,
then create a batch. With a test budget of 100 and a reservation of 60, one pending batch
fits and a second returns 429. Once the first finishes at 10 tokens, another fits. Polling
the first repeatedly must not change that outcome. Verify that another authenticated subject
in the same tenant shares the budget, another tenant cannot read its file, and forged
`x-tenant-id` headers do not change either result.

The automated `policy_identity_and_durable_batch_quota_work_over_http` test exercises this
flow through the real Praxis binary, including stopping the API before worker settlement
and restarting it afterward. PostgreSQL tests additionally cover concurrent admissions,
transaction retries, all terminal states, missing usage, overage and window expiry.

For an operator read-only view (substitute your configured batches table name):

```sql
SELECT q.tenant_id, q.batch_id, q.reserved_tokens, q.charged_tokens, q.settled_at,
       b.status, b.usage
FROM batch_gateway_batches_quota q
JOIN batch_gateway_batches b ON b.id = q.batch_id
ORDER BY q.tenant_id, q.batch_id;
```

An unsettled reservation (`settled_at IS NULL`) should belong to a nonterminal batch. If it
stays charged, inspect the [batch recovery runbook](../../../docs/runbooks/recovery.md) and
resume/cancel the batch through its normal lifecycle. Do not delete a reservation to unblock
an active batch: that would admit additional work while inference can still consume tokens.
A terminal unknown-usage charge ages out normally; fix upstream usage reporting before
assuming that estimate is accurate. Batch and quota records are retained together; this
feature does not add a retention sweep.

Backend failures fail admission closed (503 for transient database failures); no quota-bypass
fallback is enabled. A terminal write whose settlement cannot commit rolls back as a whole,
so the worker can retry safely. Restore the database, not a guessed usage total. Keep the
settlement trigger during rollback to an older binary. Disabling `batch_quota` disables new
admission enforcement and must be an intentional operator decision.
