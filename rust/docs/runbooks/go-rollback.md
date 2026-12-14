# Migrating between Go and Rust

Use `batch-gateway transfer` for a **drained maintenance-window migration** in either
direction. A raw image swap is still unsupported: Go and Rust use different catalogs.
`compat: go` changes defaults, not stored state. Use Go and Rust binaries built from this
revision or a later revision qualified by the round-trip test below; older Go builds do not
accept Rust file IDs in pagination, and older Rust builds do not accept Go UUID IDs.

## Supported boundary

Both catalogs must be initialized in the **same PostgreSQL database and schema**, and both
implementations must use the **same byte store** (filesystem root, or bucket and prefix).
The command reads the Rust configuration for database, catalog names and byte storage.
It does not translate configuration, authentication, broker settings or deployment resources.
Keep tenant keys identical across adapters: a Praxis policy tenant qualified by a trust domain
must remain that exact tenant in Go's trusted header. Preserve sealing keys for returning to Rust.

All batches must be terminal and Rust file cleanup must be complete. Stop every API,
worker, GC, adapter and other client connected to that database before running the command.
This is not an in-flight migration or a rolling, zero-downtime cutover.

The first destination must be empty. Later transfers replace the inactive catalogs only
when they still match the last handoff snapshot; independently written histories are refused.
The converter preserves public IDs, tenant ownership, terminal states, counts, metadata,
usage, structured errors, output/error references, file expirations and file bytes. It verifies
sizes and SHA-256 digests, copies to Go's canonical object key when needed, and refuses to
overwrite a different object. Historical references to already-deleted files stay references.

Go's batch GC expiry is separate from the execution deadline. Rust-origin batches get no Go
batch GC expiry; original Go retention is restored on return to Go. A Go batch with no deadline
gets `created_at + completion_window` in Rust; its original absent deadline is restored on
return. Files keep their expiration, so already-expired files remain eligible for GC.

Implementation-only metadata is retained in the handoff journal: Rust audit identity, sealed
headers and tracing fields are restored on return; Go-only metadata and header tags are
restored on return to Go. Terminal batches do not need their headers translated for execution.
Worker line-result and finalization ledgers are not imported into the other implementation.

## Procedure

1. Close admissions and let workers drain every batch to `completed`, `failed`, `expired` or
   `cancelled`. Let Rust GC finish pending file cleanup. Stop all API, worker and GC processes,
   including embedded Praxis/Envoy adapters. Keep ingress closed throughout the procedure.
2. Back up PostgreSQL, the byte store and keys as one recovery point. Check the destination's
   store, tenant mapping and transport configuration. Use separate/drained transport queues;
   this conversion does not move broker state.
3. Initialize both schemas if this is the first transfer. Run the Go API once with ingress
   closed to initialize its tables, then stop it. Run the current Rust binary's
   `batch-gateway --config rust.yaml migrate`. **Migration 6 is breaking for older Rust
   binaries:** it adds retained quota history that older readers omit. Stop those binaries
   before applying it; they cannot be restarted against schema 6.
4. Use the database owner/migration role, which can lock tables, create journal tables/functions
   and install triggers. Close inspection sessions and connection pools too. Validate first:

   ```bash
   # Rust -> Go: explicit acknowledgement that token budgets will not be enforced.
   batch-gateway --config rust.yaml transfer --to go --disable-batch-quota
   batch-gateway --config rust.yaml transfer --to go --disable-batch-quota --apply

   # Go -> Rust, including a return after Go accepted work:
   batch-gateway --config rust.yaml transfer --to rust
   batch-gateway --config rust.yaml transfer --to rust --apply
   ```

   Without `--apply`, SQL changes roll back and no objects are copied. Validation still needs
   exclusive locks and a maintenance window. The JSON result reports records, verified bytes,
   copies needed/performed and quota enforcement. Metadata is held in memory; allow capacity
   for both catalogs and their converted rows. File contents are streamed.
5. If serving roles differ from the migration role, grant them access to the new journal and
   quota-history tables before starting services. The triggers run with the caller's rights:
   serving roles need `SELECT` on `batch_gateway_handoff`, and Go needs `SELECT, INSERT, UPDATE`
   on `batch_gateway_handoff_go_usage`. Rust quota readers need `SELECT` on
   `<batches_table>_quota_history`. Existing catalog grants still apply. Keep journal data
   protected like the original database, including its header material.
6. Start only the destination API, workers and GC. Check old and new IDs, downloads, output/error
   files, lists and pagination, tenant isolation, and a new batch end to end before reopening
   traffic. Use the same steps with the opposite `--to` value to return.

Publication, quota accounting, the active-side marker and write fences commit in one SQL
transaction. A failed transaction leaves the source authoritative. Verified object copies may
remain unreferenced; a retry reuses them. Original bytes are never deleted by the converter.
A repeated command targeting the already-active side validates its data and returns
`already_active: true`; it does not reimport stale rows or bill again.

After a successful handoff, inactive catalogs reject writes, and current Rust startup/readiness
refuses to serve while Go is authoritative. Go schema initialization also encounters the write
fence when Go is inactive. These guards supplement the process shutdown requirement; they do
not prevent a misconfigured process from touching the byte store. Do not bypass the fences,
delete the journal, or restart an old process as a rollback mechanism. Run the reverse transfer
or restore the complete recovery point while everything is stopped.

## Token budgets while Go is active

Go does not implement the durable batch token budget. `--disable-batch-quota` acknowledges
this policy change and is required when quota records exist. Keep quota enforcement disabled
in the admitting adapter while Go owns the catalogs. This is a real period without budget
admission limits, even though usage remains auditable.

Existing charges survive. A database trigger records new Go terminal usage, including records
later removed by Go GC. Returning to Rust archives old charges and accounts for new Go work
once; the normal rolling window applies. Re-enable the admitting Rust adapter's quota policy
only after the transfer succeeds. See the [Praxis quota guide](../../deploy/guides/praxis-quota/README.md).

If started Go batches have missing usage, the return refuses to guess. Supply a conservative
**per-batch** estimate appropriate for those workloads on both validation and apply, for example:

```bash
batch-gateway --config rust.yaml transfer --to rust --unknown-usage-tokens 100000000
batch-gateway --config rust.yaml transfer --to rust --unknown-usage-tokens 100000000 --apply
```

Known usage uses the recorded total; batches that never started charge zero. The estimate is
not a default, and usage recorded after a charge is archived is not reconciled automatically.

## Local evidence and reproduction

`TestGoRustStateMigration` runs against real PostgreSQL 17 and a temporary filesystem store.
It exercises a Rust server process, Go production HTTP handlers and Go's PostgreSQL queue.
It covers native and Go-compatible Rust defaults, Rust -> Go -> Rust -> Go, and initial
Go -> Rust -> Go with new writes after each switch. It also checks deletion without resurrection,
quota history including GC-deleted Go rows, dry runs, live-client/active-work refusal,
missing/conflicting bytes, a failed publication and retry, stale-writer fences, and divergent
inactive state. The PostgreSQL quota test verifies that archived charges affect new admission.

```bash
cargo build --manifest-path rust/Cargo.toml --locked -p batch-gateway --bin batch-gateway
export BATCH_GATEWAY_RUST_BIN="$PWD/rust/target/debug/batch-gateway"
export TEST_POSTGRES_URL='postgres://postgres:postgres@127.0.0.1:55439/postgres?sslmode=disable'
go test ./internal/apiserver/server -run '^TestGoRustStateMigration$' -count=1 -v
```

The supplied disposable server needs `CREATE DATABASE`; each case creates and drops only its
own database. Without both variables the test skips. CI runs it explicitly. Lifecycle fixtures
are set in SQL: this is not an inference, real GC-process or cloud-store qualification. S3/GCS
and a real deployment still need the same cutover rehearsal before production use. No cluster
was changed for this local qualification.
