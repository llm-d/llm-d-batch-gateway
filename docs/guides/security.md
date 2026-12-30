# Security

This guide provides an overview of the security features in batch-gateway. It covers what is built in, what requires configuration, and links to detailed guides for each area.

## 1. Authentication

Batch-gateway delegates authentication to an external system (e.g. Envoy `ext_authz`, Kuadrant/Authorino). The API server itself does not validate credentials — it trusts that authenticated identity attributes (tenant, tier, username) are injected as HTTP headers by the upstream gateway. The auth proxy is therefore a **hard security prerequisite**; see [Multi-Tenancy Isolation](#2-multi-tenancy-isolation) for implications.

The tenant header name is configurable (`X-MaaS-Username` by default). The middleware takes the **last** entry when multiple values are present, preventing callers from injecting a spoofed identity ahead of the gateway-injected one.

Requests without the tenant header are rejected with `401`. For local development without an auth proxy, set `apiserver.config.allowAnonymousTenant: true` in the Helm values (`allow_anonymous_tenant` in the API server config) to serve them as the `default` tenant. The API server logs at startup when this is on.

To tell a request that passed through the auth proxy from one that did not, the API server also requires a shared token from the proxy:

- The token is the `apiserver-proxy-token` key of the app secret (`global.secretName`, mounted at `/etc/.secrets/`). The API server does not start without it.
- The proxy sends it in the `X-Gateway-Token` header (configurable as `input_headers.proxy_token`). With Kuadrant, add it to the batch-route AuthPolicy's `response.success.headers`; see [Kuadrant Integration](kuadrant-integration.md#4-authentication--authorization).
- The API server compares the last value in constant time and removes the header before the handlers, so it is never forwarded as a pass-through header.
- A request with a missing or wrong token gets **401**. CORS preflight requests are answered before the check.
- `allowAnonymousTenant` also turns this check off.
- The API server reads the token once at startup. To rotate it, update the secret and the proxy, then restart the API server.
- The proxy must also inject the tenant header from the authenticated identity on every request. A proxy that adds the token but lets a client-sent tenant header through lets that client act as any tenant.

A token in a Kuadrant AuthPolicy `plain.value` is readable by anyone who can read AuthPolicy objects in that namespace; restrict that access like the app secret.

Three authentication options are documented in detail:

| Option | Mechanism | Cluster Requirement |
|--------|-----------|---------------------|
| API Key | Kuadrant API Key Secrets + OPA Rego | Any Kubernetes |
| ServiceAccount Token | Kubernetes TokenReview + SubjectAccessReview | Any Kubernetes |
| User Token | OpenShift user tokens + SubjectAccessReview | OpenShift only |

See [Kuadrant Integration](kuadrant-integration.md) for full setup instructions.

## 2. Multi-Tenancy Isolation

> **Security prerequisite**: The API server does not authenticate end users. Tenant identity is derived entirely from headers injected by the upstream auth proxy (e.g. Envoy, Kuadrant/Authorino), and the API server only trusts them on requests that carry the shared proxy token (see [Authentication](#1-authentication)). Direct access to the API server port without the token gets **401**. Anyone who holds the token and can reach the port can act as any tenant, so keep it as secret as the database credentials. With `allowAnonymousTenant` on, direct access bypasses all tenant isolation.

To limit which pods can reach the API port in the cluster, enable the chart's `NetworkPolicy` and list the gateway's pods as the only peer:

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
```

The namespace and labels are examples; use your gateway's. Keep the `podSelector`: without it, every pod in the gateway's namespace can reach the API port. The policy needs a network plugin that enforces `NetworkPolicy`, and other policies that select the API server pods add to what it allows. See [Networking](networking.md#13-networkpolicy) for the observability port and the details.

All data access is scoped to the authenticated tenant:

- Every database query filters by tenant ID.
- File storage paths use SHA256-based folder names derived from the tenant ID, preventing path traversal between tenants.
- Cross-tenant access attempts return **404** (not 403), avoiding tenant enumeration.
- Batch and file records are tagged with the tenant ID at creation time.

## 3. TLS

### 3.1 API Server (Inbound)

TLS is disabled by default. When enabled, the API port accepts HTTPS only and
uses TLS 1.3 as its minimum version. It does not also accept HTTP or redirect
HTTP to HTTPS. A direct client, such as `curl`, an SDK, or a gateway that
connects to the API server with HTTPS, must support TLS 1.3. A TLS 1.2-only
client fails the TLS handshake before sending an HTTP request.

For temporary compatibility with a TLS 1.2-only client, set:

```yaml
apiserver:
  tls:
    minVersion: VersionTLS12
```

This field controls only the direct connection to the API server. If a gateway
ends TLS and sends HTTP to the API server, the gateway has its own TLS policy.
The observability port remains plain HTTP. Two certificate provisioning methods
are supported:

- **Pre-existing Kubernetes Secret** — mount a `kubernetes.io/tls` Secret.
- **cert-manager** — automated certificate issuance and renewal.

See [Networking](networking.md) for configuration details.

### 3.2 Processor (Outbound to llm-d Router)

The processor supports per-gateway TLS configuration:

- Custom CA certificates for private PKI.
- mTLS with client certificate and key.
- cert-manager-managed Secrets for automated rotation.
- Configurable via `globalInferenceGateway` (shared) or `modelGateways` (per-model).

In sync dispatch, `global.clientTLS.minVersion` controls Batch Gateway's direct inference-gateway, Redis/Valkey, and shared PostgreSQL record-store clients. In async dispatch, it controls Batch Gateway's Redis/Valkey or PostgreSQL queue producer and record-store clients; the external Async Processor opens the inference connection and uses its own `ap.tls.minVersion`.
This setting does not enable TLS. Use an `https://` gateway URL, a `rediss://` Redis/Valkey URL, and PostgreSQL `sslmode=require`, `sslmode=verify-ca`, or `sslmode=verify-full`.
With the default `VersionTLS13`, an omitted `sslmode`, `sslmode=prefer`, and `sslmode=allow` are rejected because they can use plaintext.
With the `VersionTLS12` compatibility mode, those modes are accepted but can still fall back to plaintext; use `sslmode=require`, `sslmode=verify-ca`, or `sslmode=verify-full` to require TLS.
Use `sslmode=disable` only for an intentional non-TLS database.
Set `global.clientTLS.minVersion: VersionTLS12` only when an older Batch Gateway-connected endpoint supports TLS 1.2 but not TLS 1.3. For a TLS 1.2-only endpoint used by Async Processor, set Async's `ap.tls.minVersion: "1.2"` as well.

See [Processor Inference TLS](processor-inference-tls.md) for scenario-by-scenario setup.

### 3.3 Database Connections

- **PostgreSQL**: TLS is enabled through the `postgresql-url` connection URL (for example, `?sslmode=require`, `?sslmode=verify-ca`, or `?sslmode=verify-full`).
- **Redis/Valkey**: TLS is enabled through the `redis-url` connection URL (for example, `rediss://`), and is used only by the `redis-sortedset` async transport.

## 4. Input Validation

The API server validates all inbound data before processing:

| Check | Default |
|-------|---------|
| Max file content size | 200 MB |
| Max upload request body, including multipart framing and fields | File size limit + 1 MiB (also enforced for chunked uploads) |
| Max lines per input file | 50,000 |
| JSON decoding | Strict (`DisallowUnknownFields`) |
| File purpose | Must be a known enum value |
| `expires_after` | `anchor` and `seconds` required together |

## 5. HTTP Server Hardening

The API server configures defensive timeouts and limits:

| Setting | Default | Purpose |
|---------|---------|---------|
| `MaxHeaderBytes` | 1 MB | Limits header size |
| `ReadHeaderTimeout` | 10s | Mitigates Slowloris attacks |
| `ReadTimeout` | Configurable | Bounds total request read time |
| `WriteTimeout` | Configurable | Bounds response write time |
| `IdleTimeout` | Configurable | Closes idle keep-alive connections |

## 6. Security Headers

The security headers middleware sets the following on every response:

- `X-Content-Type-Options: nosniff` — prevents MIME-type sniffing.
- `X-Frame-Options: DENY` — prevents clickjacking.
- `X-XSS-Protection: 1; mode=block` — enables browser XSS filtering.

CORS preflight (`OPTIONS`) requests receive a `204 No Content` response.

## 7. Secret Management

Sensitive values (database URLs, API keys) are stored in a Kubernetes Secret and mounted read-only at `/etc/.secrets/` in each container. The application reads secrets using `os.OpenInRoot()`, which prevents path traversal outside the mount directory.

Expected secret keys:

| Key | Purpose |
|-----|---------|
| `redis-url` | Redis connection URL |
| `postgresql-url` | PostgreSQL connection URL |
| `inference-api-key` | Global llm-d Router API key |
| `s3-secret-access-key` | S3 secret access key |
| `apiserver-proxy-token` | Shared token the auth proxy sends to the API server (required unless `allowAnonymousTenant` is on) |

Per-model API keys can also be loaded from arbitrary file paths via `api_key_file` in the gateway configuration.

## 8. Pod Security

The Helm chart defaults enforce a restricted container security posture:

```yaml
# Pod-level
podSecurityContext:
  runAsNonRoot: true
  seccompProfile:
    type: RuntimeDefault

# Container-level
securityContext:
  allowPrivilegeEscalation: false
  capabilities:
    drop:
    - ALL
  readOnlyRootFilesystem: true
```

These defaults are compatible with OpenShift's `restricted-v2` SCC and Kubernetes Pod Security Standards (`restricted` profile).

## 9. Rate Limiting

Rate limiting is delegated to Kuadrant/Limitador at the gateway layer:

- **Batch route**: request-count based (`RateLimitPolicy`).
- **LLM route**: token-based (`TokenRateLimitPolicy`), counting LLM tokens consumed in inference responses.

Both support per-tier limits using identity attributes extracted by AuthPolicy. See [Kuadrant Integration](kuadrant-integration.md) for configuration.

## 10. Observability and Audit

- **Request IDs**: a UUID is generated for each request and propagated via the `x-request-id` header.
- **Structured logging**: every log entry includes tenant ID, request ID, batch ID, and file ID where applicable.
- **Distributed tracing**: OpenTelemetry integration with configurable OTLP endpoint. PostgreSQL operations are traced when enabled.
- **Metrics**: Prometheus metrics exposed on the observability port. See [Metrics](metrics.md).

The observability port is always plain HTTP and should not be exposed externally. See [Networking](networking.md) for the port layout.

## 11. Vulnerability Reporting

Security vulnerabilities should be reported following the process in [SECURITY.md](../../SECURITY.md).
