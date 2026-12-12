# `envoy-batch-filters` (Spike)

Native **Envoy Dynamic Module** (`cdylib`) that embeds the `batch-gateway-core` Files (`/v1/files`) and Batches (`/v1/batches`) HTTP API directly inside Envoy Proxy (`v1.38.9`).

## How It Works

1. **Zero-overhead passthrough:** Non-matching routes (e.g. `/v1/chat/completions`) return `Continue` on `on_request_headers` and are routed upstream by Envoy as usual.
2. **In-process API:** Matching `/v1/files*` and `/v1/batches*` requests use `batch_gateway_core::api::{routes, owner, service}` directly against Postgres and object storage (local/S3/GCS).
3. **Async & streaming bridge:** Envoy worker threads stay non-blocking — requests are dispatched onto a shared background Tokio runtime. `POST /v1/files` streams `on_request_body` chunks over a bounded `mpsc` channel directly into `multer` without buffering the whole upload, and `GET /v1/files/{id}/content` streams chunks back via `EnvoyHttpFilterScheduler::commit` + `send_response_headers`/`send_response_data`.
4. **Flow control and cancellation:** Each bridge queues at most one 64 KiB chunk. Uploads leave excess bytes in Envoy’s watermarked buffer (128 KiB limit); downloads stop draining their channel while downstream writes are above the high watermark. A download also retains its current source chunk. Stream completion or destruction aborts the background task. A storage error after response headers resets the stream.
5. **ABI pinning:** The `Cargo.toml` SDK tag (`v1.38.9`) and `Dockerfile` Envoy image (`envoyproxy/envoy:v1.38.9`) are pinned to the same release so the Dynamic Modules C ABI matches exactly.

## Run Unit Tests (No Envoy Binary Needed)

Requires `libclang` (for `envoy-proxy-dynamic-modules-rust-sdk`'s `bindgen`):

```bash
cargo test --manifest-path rust/crates/envoy-batch-filters/Cargo.toml
```

## Build & Run in Envoy (Docker)

```bash
cd rust
docker build -f crates/envoy-batch-filters/Dockerfile -t envoy-batch-filters .
docker run --rm -p 10000:10000 envoy-batch-filters
```

Then test passthrough vs. embedded batch-gateway routes:

```bash
curl -i http://127.0.0.1:10000/v1/chat/completions   # -> 200 upstream passthrough
curl -i -X PUT http://127.0.0.1:10000/v1/files       # -> 405 Method Not Allowed (from Rust filter)
curl -i http://127.0.0.1:10000/v1/files              # -> 200 JSON list (against Postgres)
```
