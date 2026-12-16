# Async Dispatch Migration

This release supports asynchronous batch dispatch only. The processor sends
requests to `llm-d-async` queues and receives results from the matching result
queues.

Async dispatch is built in. New deployments do not set a dispatch-mode field;
they configure only the async model-to-pool mappings.

## Existing synchronous deployments

Synchronous dispatch is not converted automatically. A request that was sent
directly over HTTP may still be running when a processor is replaced. Starting
an async processor at that point can submit the same request again.

Use this migration order:

1. Stop submitting new batches.
2. Wait for active batches to become terminal, or cancel them and confirm that
   cancellation is complete.
3. Deploy the `llm-d-async` processor and its request/result queue transport.
4. Configure one `processor.config.asyncDispatch.models` entry for every model.
   Each entry must use the same inference pool and queue names as the matching
   `llm-d-async` queue.
5. Upgrade Batch Gateway with the async model-to-pool mappings.

Older releases used synchronous dispatch as the default and may not have
stored an explicit mode value. The missing field is not evidence that the
running processor is async, so drain active batches before upgrading. Remove
old `globalInferenceGateway` and synchronous `modelGateways` values from the
upgrade input; use `asyncDispatch.models` instead.

`routeKeyMethod: tenant` is not supported with async dispatch. Async pool
mappings are keyed by model ID, not by `<tenantID>/<modelID>`, so tenant-specific
pool routing is not available. Remove this field before upgrading; Helm and the
processor reject non-empty values.

If active synchronous batches cannot be drained, keep the old release running
until they finish. A forced replacement can cause duplicate inference and does
not provide a safe result conversion.

For operator-managed deployments, update the operator's pinned Batch Gateway
chart and llm-d-async chart references together. The operator must render
`asyncDispatch.models` for the new processor and must not forward
`routeKeyMethod`.

## New deployments

Configure `processor.config.asyncDispatch.models` and deploy `llm-d-async`
before the Batch Gateway processor.
