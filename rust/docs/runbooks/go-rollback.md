# Returning from Rust to Go

A direct binary or image downgrade from Rust to Go is **unsupported**. Go can start and
accept new requests while existing Rust files and batches disappear from its API. A healthy
listener therefore does not demonstrate a successful rollback. `compat: go` does not change
this boundary.

## Local result: 2026-12-14

Tested the Go implementation and Rust binary built from `905e6a23b9177b1db5f29afb38bd9cf795309cfb`
with PostgreSQL 17 and a shared temporary filesystem store, in both `native` and `go`
compatibility modes. Each case created its own database, used the same tenant and proxy token,
and stopped Rust before starting Go's production HTTP handlers over that database and store.

| Check | Observed result |
|---|---|
| Rust-created file metadata and content through Go | HTTP 404 |
| Rust batch in each of `validating`, `in_progress`, `finalizing`, `cancelling`, `completed`, `failed`, `expired`, `cancelled` | HTTP 404 through Go |
| Go lists after switching | Empty files and batches lists |
| Go's real PostgreSQL queue client | Claims zero Rust batches |
| Control: upload, create and claim a new batch through Go | Succeeds |
| Restart Rust after Go has written data | Original Rust batches readable; original file bytes unchanged |
| Go-created file and batch after returning to Rust | HTTP 404 through Rust |

The test creates batches through Rust HTTP, then sets lifecycle fixtures in SQL. It exercises
Go's production API handlers using `httptest` and the production queue client; it does not run
inference, the Go processor/GC processes, or an actual deployment rollback. Filesystem results
do not qualify S3/GCS or concurrent garbage collection. No cluster was changed.

A passing `TestRustToGoRollbackBoundary` means these **incompatibilities were reproduced**;
it is not a successful-downgrade certification.

## Reproduce

From the repository root, with a local disposable PostgreSQL server:

```bash
cargo build --manifest-path rust/Cargo.toml --locked -p batch-gateway --bin batch-gateway
export BATCH_GATEWAY_RUST_BIN="$PWD/rust/target/debug/batch-gateway"
# Point to an admin database on the disposable server; CREATE DATABASE is required.
export TEST_POSTGRES_URL='postgres://postgres:postgres@127.0.0.1:55439/postgres?sslmode=disable'
go test ./internal/apiserver/server -run '^TestRustToGoRollbackBoundary$' -count=1 -v
```

If Cargo uses a custom target directory, set `BATCH_GATEWAY_RUST_BIN` to the resulting binary.
The test creates uniquely named databases and drops only those databases, including on test
failure. It uses temporary configuration and store directories and starts the Rust listener on
loopback. Without both environment variables the test skips.

## Why an image swap is insufficient

Go stores metadata in `file_items` and `batch_items`, with JSONB `spec` and `status` documents.
Rust uses `batch_gateway_files` and `batch_gateway_batches` by default, with typed columns and
a text status, plus separate ownership, line-result, progress and quota tables. Go's startup
creates its own tables when absent. Neither implementation imports the other's rows.

Renaming tables does not translate these schemas. The Rust migration compatibility checks
apply to Rust releases; their additive-migration guarantee says nothing about Go readers.
The differential API tests use separate databases and also do not establish persistent-state
compatibility.

Additional state must be preserved for a real conversion:

- File IDs, metadata, expiration and exact storage keys. Verify downloaded bytes; do not infer
  object paths solely from a filename or tenant.
- Batch IDs, lifecycle state, counts, errors, output/error file references and terminal usage.
- Tenant identity. Praxis policy identity qualifies tenant keys with its trust domain; Go's
  header-based identity must resolve to the same ownership namespace.
- Pass-through headers. Rust normally seals them; Go expects its own plaintext representation.
  Conversion would need the original keys and an explicit treatment of sensitive headers.
- In-flight work: ownership epochs, leases, staged inputs, submitted request IDs and results.
  Go's queue and resumable-entry ledger do not consume Rust's worker ledger.
- Quota policy. Go does not consult the Rust batch reservation ledger. Keeping its PostgreSQL
  trigger does not enforce admission or settle work written into Go's separate tables.

## Cutover requirements

Until a converter or compatibility layer is implemented and tested, keep Rust serving the
state it accepted. If a Rust release needs an emergency rollback, use a previously qualified
**Rust** image whose migration compatibility permits it.

For an eventual Go cutover:

1. Stop new admissions and drain Rust work to terminal states. Do not point Go workers at
   Rust transport queues as a recovery mechanism. Shared transport access is not a ledger
   conversion, and this test does not qualify cross-consumption of queued results.
2. Preserve the database, byte store, sealing keys and identity mapping. An old pre-Rust backup
   does not contain files or jobs accepted afterward.
3. Convert retained files and terminal batches with IDs and ownership intact, or retain an
   explicitly routed Rust API for historical state. Draining alone does not preserve reads,
   downloads or listing after switching to Go. No such converter or routing layer is supplied
   by this change.
4. Define quota enforcement before reopening admission; switching to Go removes the current
   Rust adapter's token-budget enforcement.
5. Qualify reads, downloads, pagination, tenant isolation, new work, expiration and GC against
   a restored copy, then test returning to Rust after Go has accepted writes. Keep the original
   state available until both directions have been verified.

An in-flight, zero-downtime downgrade needs a separate bidirectional state/ownership design.
Do not treat a restart test or wire-compatible API as evidence that this exists.
