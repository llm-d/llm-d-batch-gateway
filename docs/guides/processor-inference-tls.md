# Inference TLS with Async Dispatch

Batch Gateway no longer opens inference HTTPS connections directly. The
`llm-d-async` processor owns the downstream gateway URL, TLS settings, client
certificates, and retry settings.

Configure TLS on the `llm-d-async` queue that serves the model pool. Batch
Gateway only needs the async pool and queue mapping:

```yaml
processor:
  config:
    asyncDispatch:
      models:
        llama-3:
          inferencePoolName: llama-pool
          requestQueueName: llm-d-async:requests:llama-pool
          resultQueueName: llm-d-async:results:llama-pool
```

Mount any TLS Secret on the `llm-d-async` deployment and configure its queue
with the CA or mTLS fields supported by that Async chart version. See the
[llm-d-async TLS documentation](https://github.com/llm-d/llm-d-async) for the
exact chart fields.

For Batch API server TLS, use the `apiserver.tls` fields in the
[Kubernetes deployment guide](deploy-k8s.md).
