# difftest

Runs the Go gateway and the Rust gateway side by side and diffs their HTTP behavior.

For the no-EPP/no-broker backend, the [direct-dispatch suite](direct/README.md) runs
both complete gateways through a scripted HTTP/TLS fault matrix, concurrency and
AIMD checks, and actual worker process kills.

```sh
just diff-up-rust   # build and start both gateways plus their dependencies
just difftest       # run every scenario, Go on the left, Rust on the right
```

Exit status: 0 when every scenario matches, 1 on any difference outside the allowlist, a stale
metrics allowlist entry or a scenario error, 2 for bad arguments. The text report goes to stdout;
the full JSON report with raw and normalized transcripts goes to
`rust/target/difftest/report.json` and into the run directory (see [Metrics](#metrics)).

## Recipes (run from `rust/`)

- `just diff-up`: Postgres, Redis, SeaweedFS (S3), vllm-vcr replaying `fixtures/vcr-dataset.jsonl`,
  the llm-d-async worker, the Go apiserver, processor and gc, and Vector recording every metrics
  endpoint. Go listens on `127.0.0.1:18080`.
- `just diff-up-rust`: the same plus the `rust-gateway` service on `127.0.0.1:18180`.
- `just diff-up-rust-sql`: the same with the Rust gateway on the llm-d-async SQL transport
  (`config/rust-gateway-sql.yaml` and the `llm-d-async-sql` worker).
- `just diff-up-rust-compat-go`: like `diff-up-rust`, with the Rust gateway on `compat: go`
  (`config/rust-gateway-compat-go.yaml`). `just difftest` then reports as stale the allowlist
  entries for the differences `compat: go` removes.
- `just diff-up-praxis`: like `diff-up`, with Vector recording the praxis filters of
  `just praxis-serve` as the right side (see [Praxis](#praxis)).
- `just diff-down`: stop everything and delete the volumes.
- `just difftest *args`: run the diff. `--list` shows scenarios, `-s NAME` picks some.
- `just difftest-praxis *args`: Go against the praxis filters, transcripts and metrics, on the
  scenarios that need no worker.
- `just difftest-self`: Go against Go with an empty allowlist and `--no-metrics` (both sides
  would read the same Go processes). It must pass; if it does not, the harness is wrong, not the
  gateway.
- `just difftest-sdk *args`: the official `openai` Python client against both gateways (uv, pytest).
  Unreachable gateways are skipped.
- `just diff-logs SERVICE`: follow one service's logs.

## Pointing at gateways that are already running

`just difftest --left URL --right URL` (or `DIFFTEST_LEFT` / `DIFFTEST_RIGHT`). Each side has
`--*-tenant-header` and `--*-tenant-prefix`; every scenario attempt uses fresh tenants, so a
shared database is fine. The SDK suite reads `DIFFTEST_SDK_TARGETS=go=URL,rust=URL`. Vector
records only the right-hand target its `right` source names (see [Praxis](#praxis)); for any
other gateway pass `--no-metrics`.

## Praxis

`--right-kind praxis` (`DIFFTEST_RIGHT_KIND`, default `standalone`) says the right side is the
praxis-embedded filters. Allowlist entries with a `right_kind` apply only to runs against that
kind: elsewhere they neither cover differences nor go stale.

```sh
just praxis-serve       # praxis-ai with the filters on 127.0.0.1:18280, /metrics on 0.0.0.0:18281
just diff-up-praxis     # the Go stack, with Vector scraping praxis as the right side
just difftest-praxis    # files-crud, files-list-pagination, files-upload-validation,
                        # batches-create-validation, batches-cancel-before-start, unknown-ids
```

`praxis-serve` binds the praxis admin listener to `0.0.0.0` so the Vector container can reach
it through the host gateway (praxis answers a loopback-bound admin listener only for a loopback
`Host`); this is for local testing only, set `PRAXIS_E2E_ADMIN_HOST=127.0.0.1` on a shared
network. The `right` source comes from `config/vector-right-<kind>.yaml`, picked by
`DIFFTEST_RIGHT_KIND` when the stack starts; the praxis one scrapes `praxis:18281`, which the
compose file maps to the host. No worker runs against the praxis filters, so the scenarios that
wait for a batch to finish (including `batches-list-pagination`) are not run.

## Adding a scenario

Implement `Scenario` in `src/scenario/` and add it to `scenario::all()`. Use `SideCtx::send` with
`Call::...record("step")` for exchanges to compare, and `SideCtx::observe` for derived facts.
Mark arrays whose order is not part of the contract with `.unordered(pointer)` and values that
legitimately vary with `.masked(pointer)`; list metric families whose deltas depend on the same
timing in `Scenario::masked_metrics`. Return `ScenarioError::Precondition` when timing
prevented the setup; the runner retries with fresh tenants (`--attempts`). A scenario must not
leave work running when it ends (wait for the batches it creates), or its metric deltas land in
the next scenario.

Normalization: ids become `<file:N>`, `<batch:N>` and so on by first appearance (shapes are
compared in the synthetic `id-shapes` step), timestamps become `<ts>` with ordering checks,
`expires_at` becomes `created_at+Ns`, JSON key order and whitespace are ignored.

## Allowlist

`allowlist.json` lists intended differences. Each entry has `scenario` and `step` (a name or
`*`), `path` (a JSON pointer into `{status, headers, body}`; `*` matches one segment, a final `**`
matches the rest), optional `kind`, optional exact `left` / `right` values, optional
`right_kind` (`standalone` or `praxis`, see [Praxis](#praxis)), and a one-sentence
`reason`. Entries that cover nothing in a scenario that ran are reported as stale; delete them.
Metrics entries live in a separate `metrics` array (see below).

## Metrics

Metrics fidelity is part of every run unless `--no-metrics` is given. `docs/metrics.md` states
the policy and maps every Go family.

**Recording.** The `vector` service (`timberio/vector:0.63.0-debian`, profile `metrics`, started
by every `stack.sh up`) scrapes every endpoint once a second and appends each scrape to NDJSON
under `rust/target/difftest/vector/` (emptied on each `stack.sh up`):

```text
metrics/left/go-apiserver.ndjson     go-apiserver:8081/metrics
metrics/left/go-processor.ndjson     go-processor:9090/metrics
metrics/left/go-gc.ndjson            go-gc:9091/metrics
metrics/right/rust-gateway.ndjson    rust-gateway:9090/metrics (or praxis.ndjson, praxis:18281)
metrics/shared/llm-d-async.ndjson    llm-d-async:9090/metrics (and llm-d-async-sql with rust-sql)
metrics/shared/vcr.ndjson            vcr:8000/metrics
markers.ndjson                       scenario markers posted by the runner
```

Each line is one Vector metric event in its native JSON encoding: `name`, `tags` (the series
labels plus `endpoint`, `instance`, `difftest_side`, `difftest_target`), `timestamp` (Vector's
scrape time, RFC 3339 UTC), `kind` and one of `counter.value`, `gauge.value`,
`aggregated_histogram` (`buckets[]` of `upper_limit` and per-bucket `count`, not cumulative, `+Inf`
omitted; `count`; `sum`) or `aggregated_summary`. One scrape of one endpoint is the set of lines
sharing a `timestamp`. Every scrape is kept, so the recording also serves throughput and latency
comparisons between the gateways. The config is `config/vector.yaml` plus the `right` source of
`config/vector-right-<kind>.yaml`.

**Markers.** The runner posts a marker to Vector (`--marker-url`, default
`http://127.0.0.1:18686/markers`) before and after every attempt of every scenario on each side,
and at the start and end of the run: `{marker, run, scenario, side, phase, wall_clock}`, where
`side` is `left`, `right` or `run`, `phase` is `start` or `end` and `wall_clock` is the runner's
clock. Vector adds `timestamp` on the clock the samples use, which is the one the runner relies on.

**Run directory.** Each run gets `rust/target/difftest/runs/<UTC start>-<run id>/` with the slice
of every file above that the run appended (`metrics/<side>/<target>.ndjson`, `markers.ndjson`)
and `report.json`. The runner prints its path. Nothing is overwritten; delete old runs by hand
(a full run is about 15 MB).

**Comparison.** With metrics on, scenarios run one at a time (`--jobs` is ignored) so each
scenario's deltas are its own. For each side and scenario the runner takes the last scrape at or
before the first start marker and the first scrape at least `--metrics-settle-ms` (2500) after
the last end marker in which every gauge family both sides export is back at its start value
(up to `--metrics-timeout-secs`). The Go processes are summed per series. Then:

- families (whole run): every family either side exported must exist on both with the same type,
  label names and histogram bounds (`family_missing_on_left`, `family_missing_on_right`,
  `family_shape`); help text is not compared;
- per scenario, over families both sides export with the same shape: counter and histogram count
  deltas per series must be equal (`delta`); a histogram sum that moved on one side only is a
  `sum_presence` difference (duration and size values are not compared); every gauge series must
  end where it started on each side (`gauge_not_restored`);
- requests the harness makes only to wait for a batch (unrecorded `GET /v1/batches/{batch_id}`
  polls) are subtracted from `http_requests_total` and `http_request_duration_seconds`, since how
  often it polls depends on each gateway's speed.

**Allowlist.** Entries in the `metrics` array name one family exactly (no wildcards): `check`,
`family`, `scenario` (required for `delta`, `sum_presence` and `gauge_not_restored`, absent for
family checks), optional `series` (labels the series must carry), optional `side` (gauge checks
only), optional exact `left` / `right` values, optional `right_kind`, and `reason`. A family
entry is stale when the family was exported by either side and the entry matched nothing; a
scenario entry is stale when its scenario ran and the entry matched nothing. Stale metrics
entries fail the run.

The text report ends with a `metrics:` line (recorded endpoints, compared families, allowed family
differences), any failing family differences and stale entries, and `metrics recording: <run
directory>`; per scenario it lists failing metrics differences and the number allowed. The JSON
report has the same under `metrics` and `scenarios[].metrics`.
