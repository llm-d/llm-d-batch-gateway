"""Real-model acceptance test of the batch gateway.

Scenarios of both variants, each with a fresh tenant:

* bulk: a few hundred chat completions complete, each line exactly once, in
  input order, with token usage in every body.
* rejected: lines the model server refuses count as failed, the rest complete.
* invalid-input: malformed and duplicate lines fail the batch with line errors.
* cancel: a batch cancelled mid-flight ends cancelled with partial output.

Scenarios of the gateway variant (--variant gateway), which also needs the
Jaeger, endpoint picker metrics, inference gateway and llm-d-async metrics
URLs. Each waits for an idle pool first:

* trace: one trace runs from the client's traceparent through the API, the
  worker, llm-d-async, the endpoint picker and vLLM.
* path: every line went through the endpoint picker with the tenant as
  fairness ID and the batch objective's priority.
* saturation: a pool saturated by one batch queues lines in the endpoint
  picker instead of rejecting them, and every line completes.
* fairness: a small batch submitted behind a large one of another tenant is
  served interleaved under round-robin fairness, and only after it under the
  global-strict control.
* priority: interactive requests sent to the gateway during a saturating batch
  are served ahead of the queued batch lines.
* ttl-retry: lines whose queue TTL expires are retried and still complete.
* ttl-expire: a batch whose completion window ends while lines are queued
  ends expired with consistent counts and files.

Scenarios of the audio variant (--variant audio), which transcribe a short
recording with Whisper:

* media: a tenant's own s3:// file and a data: URL are transcribed; a signed
  GCS URL that expires before the deadline, one without a provider and an
  unrouted model each fail their line alone.
* media-rejected: another tenant's s3:// file, a path out of the tenant's
  folder and a signed URL of another host each fail the batch.
* media-gcs: a signed GCS URL is transcribed and one of a missing object
  fails alone. Runs when --gcs-bucket and --gcs-service-account are given,
  and signs with the caller's gcloud login.

fairness, priority and the ttl scenarios size their batches from the pool's
throughput, measured once per line length by a burst of concurrent
interactive requests on an idle pool, so each creates its condition on faster
or slower hardware.

Writes a JSON report with wall times, per-status counts and each scenario's
measurements; exits 1 when any scenario fails. Measurements that depend on
timing name their tolerance in the report.
"""

from __future__ import annotations

import argparse
import json
import math
import os
import re
import secrets
import statistics
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from collections import Counter
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal

import openai
from openai.types import Batch

import media

TERMINAL = frozenset({"completed", "failed", "expired", "cancelled"})
ENDPOINT: Literal["/v1/chat/completions"] = "/v1/chat/completions"
VARIANTS = ("direct", "gateway", "audio")
BASE_SCENARIOS = ("bulk", "rejected", "invalid-input", "cancel")
GATEWAY_SCENARIOS = ("trace", "path", "saturation", "fairness", "priority", "ttl-retry", "ttl-expire")
AUDIO_SCENARIOS = ("media", "media-rejected")
GCS_SCENARIOS = ("media-gcs",)
SCENARIOS = GATEWAY_SCENARIOS + BASE_SCENARIOS + AUDIO_SCENARIOS + GCS_SCENARIOS
NO_PROVIDER_MODEL = "e2e-no-provider"
OBJECTIVE_HEADER = "x-llm-d-inference-objective"
TRACE_SERVICES = ("batch-gateway-api", "batch-gateway-worker", "llm-d-async", "llm-d-router/epp", "vllm")
BATCH_PRIORITY = "-10"
STRICT_PRIORITY = "-20"
TTL_PRIORITY = "-30"
INTERACTIVE_PRIORITY = "100"
STRICT_MODEL = "e2e-strict"
TTL_MODEL = "e2e-ttl"
QUEUE_SIZE = "llm_d_epp_flow_control_queue_size"
QUEUE_WAIT = "llm_d_epp_flow_control_request_queue_duration_seconds"
FLOW_OUTCOMES = "llm_d_epp_flow_control_requests_total"
SATURATION = "llm_d_epp_flow_control_pool_saturation"
RUNNING = "llm_d_epp_request_running"
PRIORITY_BACKLOG = 20
PRIORITY_MARGIN = 1.5
TTL_EXPIRE_MARGIN = 2.0


@dataclass(frozen=True)
class Settings:
    """Command line settings."""

    base_url: str
    tenant_header: str
    proxy_token_header: str
    proxy_token: str | None
    model: str
    lines: int
    cancel_lines: int
    report: Path
    batch_timeout: float
    poll_interval: float
    pass_through_header: str
    cancel_after: float
    scenarios: tuple[str, ...]
    variant: str
    jaeger_url: str | None
    epp_metrics_url: str | None
    inference_url: str | None
    async_metrics_url: str | None
    idle_timeout: float
    throughput_requests: int
    async_concurrency: int
    trace_lines: int
    saturation_lines: int
    fairness_large_seconds: float
    fairness_small_seconds: float
    fairness_round_robin_min: float
    fairness_strict_max: float
    priority_requests: int
    priority_factor: float
    queue_ttl: float
    ttl_retry_seconds: float
    ttl_window: str
    files_bucket: str
    gcs_bucket: str | None
    gcs_service_account: str | None
    signatures: Path | None

    def identity_headers(self, tenant: str) -> dict[str, str]:
        """The tenant header with `tenant`, and the proxy token when one is set."""
        headers = {self.tenant_header: tenant}
        if self.proxy_token is not None:
            headers[self.proxy_token_header] = self.proxy_token
        return headers


@dataclass(frozen=True)
class Usage:
    """Token usage of one response body."""

    prompt_tokens: int
    completion_tokens: int
    total_tokens: int


@dataclass(frozen=True)
class ResultLine:
    """One line of an output or error file."""

    request_id: str
    custom_id: str
    status_code: int | None
    response_request_id: str | None
    error_code: str | None
    usage: Usage | None
    body_object: str | None
    body_model: str | None
    created: int | None


@dataclass
class Outcome:
    """The result of one scenario, as written to the report."""

    name: str
    passed: bool = True
    failures: list[str] = field(default_factory=list)
    tenant: str | None = None
    batch_id: str | None = None
    status: str | None = None
    wall_seconds: float = 0.0
    request_counts: dict[str, int] = field(default_factory=dict)
    output_lines: int = 0
    error_lines: int = 0
    status_codes: dict[str, int] = field(default_factory=dict)
    error_codes: dict[str, int] = field(default_factory=dict)
    batch_errors: list[dict[str, str | int | None]] = field(default_factory=list)
    usage: dict[str, int] = field(default_factory=dict)
    measurements: dict[str, object] = field(default_factory=dict)

    def check(self, condition: bool, message: str) -> None:
        """Record `message` as a failure unless `condition` holds."""
        if not condition:
            self.passed = False
            self.failures.append(message)


def as_dict(value: object, what: str) -> dict[str, object]:
    """`value` as a JSON object, or ValueError naming `what`."""
    if not isinstance(value, dict):
        raise ValueError(f"{what} is not a JSON object")
    return {str(key): item for key, item in value.items()}


def as_list(value: object, what: str) -> list[object]:
    """`value` as a JSON array, or ValueError naming `what`."""
    if not isinstance(value, list):
        raise ValueError(f"{what} is not a JSON array")
    return list(value)


def as_int(value: object, what: str) -> int:
    """`value` as a JSON integer, or ValueError naming `what`."""
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{what} is not an integer")
    return value


def optional_str(value: object) -> str | None:
    """`value` if it is a string."""
    return value if isinstance(value, str) else None


def optional_int(value: object) -> int | None:
    """`value` if it is an integer."""
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def parse_line(raw: str) -> ResultLine:
    """Parse one output or error file line."""
    line = as_dict(json.loads(raw), "line")
    request_id = optional_str(line.get("id"))
    custom_id = optional_str(line.get("custom_id"))
    if request_id is None or custom_id is None:
        raise ValueError(f"line without id or custom_id: {raw[:200]}")
    response = line.get("response")
    error = line.get("error")
    if response is not None:
        response_object = as_dict(response, "response")
        body = response_object.get("body")
        usage: Usage | None = None
        body_object: str | None = None
        body_model: str | None = None
        created: int | None = None
        if isinstance(body, dict):
            body_fields = as_dict(body, "body")
            body_object = optional_str(body_fields.get("object"))
            body_model = optional_str(body_fields.get("model"))
            created = optional_int(body_fields.get("created"))
            raw_usage = body_fields.get("usage")
            if isinstance(raw_usage, dict):
                usage_fields = as_dict(raw_usage, "usage")
                usage = Usage(
                    prompt_tokens=as_int(usage_fields.get("prompt_tokens"), "prompt_tokens"),
                    completion_tokens=as_int(usage_fields.get("completion_tokens"), "completion_tokens"),
                    total_tokens=as_int(usage_fields.get("total_tokens"), "total_tokens"),
                )
        return ResultLine(
            request_id=request_id,
            custom_id=custom_id,
            status_code=as_int(response_object.get("status_code"), "status_code"),
            response_request_id=optional_str(response_object.get("request_id")),
            error_code=None,
            usage=usage,
            body_object=body_object,
            body_model=body_model,
            created=created,
        )
    error_object = as_dict(error, "error")
    return ResultLine(
        request_id=request_id,
        custom_id=custom_id,
        status_code=None,
        response_request_id=None,
        error_code=optional_str(error_object.get("code")),
        usage=None,
        body_object=None,
        body_model=None,
        created=None,
    )


def chat_line(custom_id: str, model: str, prompt: str, max_tokens: int, **extra: object) -> str:
    """One chat completion request line."""
    body: dict[str, object] = {
        "model": model,
        "messages": [{"role": "user", "content": prompt}],
        "max_tokens": max_tokens,
        "temperature": 0,
    }
    body.update(extra)
    return json.dumps({"custom_id": custom_id, "method": "POST", "url": ENDPOINT, "body": body})


def fixed_lines(prefix: str, count: int, model: str, max_tokens: int) -> tuple[list[str], list[str]]:
    """`count` lines that each generate exactly `max_tokens` tokens, and their custom_ids."""
    ids = [f"{prefix}-{index:05d}" for index in range(count)]
    lines = [
        chat_line(custom_id, model, f"Count upwards from {index}.", max_tokens, ignore_eos=True)
        for index, custom_id in enumerate(ids)
    ]
    return lines, ids


@dataclass(frozen=True)
class Sample:
    """One sample of a Prometheus text exposition."""

    name: str
    labels: Mapping[str, str]
    value: float


def parse_labels(text: str, start: int) -> tuple[dict[str, str], int]:
    """The label set starting after the `{` at `start - 1`, and the index after its `}`."""
    labels: dict[str, str] = {}
    index = start
    while True:
        while index < len(text) and text[index] in " ,":
            index += 1
        if index >= len(text):
            raise ValueError(f"unterminated label set: {text[:200]}")
        if text[index] == "}":
            return labels, index + 1
        equals = text.index("=", index)
        key = text[index:equals].strip()
        if text[equals + 1] != '"':
            raise ValueError(f"unquoted label value: {text[:200]}")
        value: list[str] = []
        index = equals + 2
        while text[index] != '"':
            if text[index] == "\\":
                escaped = text[index + 1]
                value.append("\n" if escaped == "n" else escaped)
                index += 2
            else:
                value.append(text[index])
                index += 1
        labels[key] = "".join(value)
        index += 1


def parse_metrics(text: str) -> list[Sample]:
    """The samples of a Prometheus text exposition."""
    samples: list[Sample] = []
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        brace = line.find("{")
        space = line.find(" ")
        if brace != -1 and (space == -1 or brace < space):
            name = line[:brace]
            labels, end = parse_labels(line, brace + 1)
            rest = line[end:]
        else:
            name = line[:space]
            labels = {}
            rest = line[space:]
        samples.append(Sample(name=name, labels=labels, value=float(rest.split()[0])))
    return samples


class Metrics:
    """One scrape of a metrics endpoint."""

    def __init__(self, samples: list[Sample]) -> None:
        self.samples = samples

    def select(self, name: str, labels: Mapping[str, str]) -> list[Sample]:
        """Samples of `name` whose labels include `labels`."""
        return [
            sample
            for sample in self.samples
            if sample.name == name and all(sample.labels.get(key) == value for key, value in labels.items())
        ]

    def total(self, name: str, **labels: str) -> float:
        """Sum of the samples of `name` matching `labels`."""
        return sum(sample.value for sample in self.select(name, labels))

    def highest(self, name: str, **labels: str) -> float:
        """Largest sample of `name` matching `labels`; 0 when there is none."""
        return max((sample.value for sample in self.select(name, labels)), default=0.0)

    def outcomes(self, name: str, prefixes: tuple[str, ...], **labels: str) -> float:
        """Sum of the samples of `name` matching `labels` whose `outcome` starts with one of `prefixes`."""
        return sum(
            sample.value
            for sample in self.select(name, labels)
            if sample.labels.get("outcome", "").startswith(prefixes)
        )

    def counters(self, prefix: str) -> dict[str, float]:
        """Every counter whose name starts with `prefix`, summed over its labels."""
        totals: dict[str, float] = {}
        for sample in self.samples:
            if sample.name.startswith(prefix) and sample.name.endswith("_total"):
                totals[sample.name] = totals.get(sample.name, 0.0) + sample.value
        return totals


def get(url: str, timeout: float = 10.0) -> bytes:
    """The body of a GET of `url`."""
    with urllib.request.urlopen(url, timeout=timeout) as response:
        body: bytes = response.read()
        return body


def scrape(url: str) -> Metrics:
    """Scrape a Prometheus text endpoint."""
    return Metrics(parse_metrics(get(url).decode()))


def delta(before: Metrics, after: Metrics, name: str, **labels: str) -> float:
    """How much the samples of `name` matching `labels` grew."""
    return after.total(name, **labels) - before.total(name, **labels)


def mean_queue_wait(before: Metrics, after: Metrics, **labels: str) -> float | None:
    """Mean endpoint picker queue wait, in seconds, of the requests matching `labels` that left the
    queue between the scrapes; None when none did."""
    count = delta(before, after, f"{QUEUE_WAIT}_count", **labels)
    if count <= 0:
        return None
    return delta(before, after, f"{QUEUE_WAIT}_sum", **labels) / count


def counter_deltas(before: Metrics, after: Metrics, prefix: str) -> dict[str, float]:
    """Growth of every counter starting with `prefix` that grew."""
    start = before.counters(prefix)
    return {
        name: value - start.get(name, 0.0)
        for name, value in sorted(after.counters(prefix).items())
        if value != start.get(name, 0.0)
    }


class Watch:
    """Scrapes a metrics endpoint every second in the background and keeps the largest value each
    probe saw."""

    def __init__(self, url: str, probes: Mapping[str, Callable[[Metrics], float]]) -> None:
        self.url = url
        self.probes = dict(probes)
        self.highest: dict[str, float] = {name: 0.0 for name in probes}
        self.scrapes = 0
        self.errors = 0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> Watch:
        self._thread.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join()

    def _run(self) -> None:
        while not self._stop.is_set():
            try:
                metrics = scrape(self.url)
            except (OSError, ValueError):
                self.errors += 1
            else:
                self.scrapes += 1
                for name, probe in self.probes.items():
                    self.highest[name] = max(self.highest[name], probe(metrics))
            self._stop.wait(1.0)


@dataclass(frozen=True)
class Span:
    """One span of a Jaeger trace."""

    span_id: str
    parent_id: str | None
    operation: str
    service: str
    tags: Mapping[str, str]


def fetch_trace(jaeger_url: str, trace_id: str) -> list[Span]:
    """The spans Jaeger holds for `trace_id`; none while it holds none."""
    try:
        raw = get(f"{jaeger_url.rstrip('/')}/api/traces/{trace_id}")
    except urllib.error.HTTPError as error:
        if error.code == 404:
            return []
        raise
    spans: list[Span] = []
    for trace in as_list(as_dict(json.loads(raw), "trace response").get("data"), "data"):
        trace_object = as_dict(trace, "trace")
        services = {
            process_id: optional_str(as_dict(process, "process").get("serviceName")) or ""
            for process_id, process in as_dict(trace_object.get("processes"), "processes").items()
        }
        for raw_span in as_list(trace_object.get("spans"), "spans"):
            span = as_dict(raw_span, "span")
            parent: str | None = None
            for reference in as_list(span.get("references", []), "references"):
                reference_object = as_dict(reference, "reference")
                if reference_object.get("refType") == "CHILD_OF":
                    parent = optional_str(reference_object.get("spanID"))
                    break
            tags: dict[str, str] = {}
            for tag in as_list(span.get("tags", []), "tags"):
                tag_object = as_dict(tag, "tag")
                key = optional_str(tag_object.get("key"))
                if key is not None:
                    tags[key] = str(tag_object.get("value"))
            spans.append(
                Span(
                    span_id=optional_str(span.get("spanID")) or "",
                    parent_id=parent,
                    operation=optional_str(span.get("operationName")) or "",
                    service=services.get(optional_str(span.get("processID")) or "", ""),
                    tags=tags,
                )
            )
    return spans


class Gateway:
    """The batch and file calls the scenarios make, as one tenant."""

    def __init__(self, settings: Settings, tenant: str) -> None:
        self.settings = settings
        self.tenant = tenant
        self.client = openai.OpenAI(
            base_url=f"{settings.base_url.rstrip('/')}/v1",
            api_key="e2e",
            default_headers=settings.identity_headers(tenant),
            max_retries=3,
            timeout=120.0,
        )

    def close(self) -> None:
        """Release the HTTP client."""
        self.client.close()

    def submit(
        self,
        lines: Iterable[str],
        headers: Mapping[str, str] | None = None,
        window: str = "24h",
        endpoint: str = ENDPOINT,
    ) -> Batch:
        """Upload `lines` as an input file and create a batch over it, sending `headers` on the create."""
        content = "".join(f"{line}\n" for line in lines).encode()
        uploaded = self.client.files.create(file=("input.jsonl", content), purpose="batch")
        extra = {self.settings.pass_through_header: f"e2e-{uuid.uuid4().hex}"}
        extra.update(headers or {})
        return self.client.batches.create(
            input_file_id=uploaded.id,
            endpoint=endpoint,  # type: ignore[arg-type]
            completion_window=window,  # type: ignore[arg-type]
            extra_headers=extra,
        )

    def wait(self, batch_id: str, until: Callable[[Batch], bool], timeout: float) -> Batch:
        """Poll the batch until `until` holds, or raise TimeoutError."""
        deadline = time.monotonic() + timeout
        while True:
            batch = self.client.batches.retrieve(batch_id)
            if until(batch):
                return batch
            if time.monotonic() >= deadline:
                raise TimeoutError(f"batch {batch_id} still {batch.status} after {timeout:.0f}s")
            time.sleep(self.settings.poll_interval)

    def finish(self, batch_id: str) -> Batch:
        """Poll the batch until it is terminal."""
        return self.wait(batch_id, lambda batch: batch.status in TERMINAL, self.settings.batch_timeout)

    def lines(self, file_id: str | None) -> list[ResultLine]:
        """The parsed lines of an output or error file; none for no file."""
        if file_id is None:
            return []
        text = self.client.files.content(file_id).text
        return [parse_line(raw) for raw in text.splitlines() if raw.strip()]


@dataclass(frozen=True)
class Throughput:
    """How fast the saturated pool served a burst of identical interactive requests."""

    max_tokens: int
    requests: int
    seconds: float
    highest_queued: float

    def lines_per_second(self) -> float:
        """Requests served per second."""
        return self.requests / self.seconds

    def lines_for(self, seconds: float) -> int:
        """Lines of `max_tokens` tokens that keep the pool busy for `seconds`."""
        return math.ceil(self.lines_per_second() * seconds)

    def report(self) -> dict[str, object]:
        """The measurement as written to the report."""
        return {**asdict(self), "lines_per_second": round(self.lines_per_second(), 3)}


class Env:
    """Settings, tenants, observation endpoints and pool measurements shared by the scenarios."""

    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.gateways: list[Gateway] = []
        self.throughputs: dict[int, Throughput] = {}
        self.signatures: list[str] = []
        self.cached_clip: bytes | None = None

    def clip(self) -> bytes:
        """The recording the media scenarios transcribe, fetched once."""
        if self.cached_clip is None:
            self.cached_clip = media.fetch_clip()
        return self.cached_clip

    def signed(self, url: str) -> str:
        """`url`, whose signature must not appear in any batch, file or log."""
        self.signatures.append(media.signature_of(url))
        return url

    def upload_clip(self, gateway: Gateway) -> str:
        """Upload the recording as a file of the tenant of `gateway`; its byte store key."""
        uploaded = gateway.client.files.create(file=("clip.wav", self.clip()), purpose="user_data")
        return media.object_key(gateway.tenant, uploaded.id)

    def throughput(self, outcome: Outcome, max_tokens: int) -> Throughput:
        """The pool's throughput for lines of `max_tokens` tokens, measured on an idle pool the first time
        a scenario asks; recorded in `outcome`."""
        measured = self.throughputs.get(max_tokens)
        if measured is None:
            self.wait_idle(outcome)
            measured = measure_throughput(self, max_tokens)
            self.throughputs[max_tokens] = measured
        outcome.measurements[f"throughput_{max_tokens}_tokens"] = measured.report()
        return measured

    def tenant(self) -> Gateway:
        """A gateway client for a fresh tenant."""
        gateway = Gateway(self.settings, f"e2e-{uuid.uuid4().hex}")
        self.gateways.append(gateway)
        return gateway

    def close(self) -> None:
        """Release every client."""
        for gateway in self.gateways:
            gateway.close()

    def epp_url(self) -> str:
        """The endpoint picker metrics URL, or ValueError."""
        return required(self.settings.epp_metrics_url, "--epp-metrics-url")

    def epp(self) -> Metrics:
        """Scrape the endpoint picker."""
        return scrape(self.epp_url())

    def llm_d_async(self) -> Metrics:
        """Scrape llm-d-async."""
        return scrape(required(self.settings.async_metrics_url, "--async-metrics-url"))

    def wait_idle(self, outcome: Outcome) -> None:
        """Wait until the endpoint picker has held nothing queued or running for five seconds."""
        deadline = time.monotonic() + self.settings.idle_timeout
        quiet_since: float | None = None
        started = time.monotonic()
        while True:
            metrics = self.epp()
            busy = metrics.total(QUEUE_SIZE) + metrics.total(RUNNING)
            now = time.monotonic()
            if busy > 0:
                quiet_since = None
            elif quiet_since is None:
                quiet_since = now
            elif now - quiet_since >= 5.0:
                outcome.measurements["idle_wait_seconds"] = round(now - started, 3)
                return
            if now >= deadline:
                raise TimeoutError(f"the pool still had {busy:.0f} requests after {self.settings.idle_timeout:.0f}s")
            time.sleep(1.0)


def required(value: str | None, flag: str) -> str:
    """`value`, or ValueError naming the flag that sets it."""
    if value is None:
        raise ValueError(f"this scenario needs {flag}")
    return value


def record_batch(outcome: Outcome, batch: Batch) -> None:
    """Copy the batch status and counts into the outcome."""
    outcome.batch_id = batch.id
    outcome.status = batch.status
    if batch.request_counts is not None:
        outcome.request_counts = {
            "total": batch.request_counts.total,
            "completed": batch.request_counts.completed,
            "failed": batch.request_counts.failed,
        }
    if batch.errors is not None and batch.errors.data:
        outcome.batch_errors = [
            {"code": error.code, "line": error.line, "param": error.param, "message": error.message}
            for error in batch.errors.data
        ]


def record_lines(outcome: Outcome, output: list[ResultLine], errors: list[ResultLine]) -> None:
    """Count output and error lines by HTTP status, error code and tokens."""
    outcome.output_lines = len(output)
    outcome.error_lines = len(errors)
    outcome.status_codes = dict(Counter(str(line.status_code) for line in output))
    outcome.error_codes = dict(Counter(str(line.error_code) for line in errors))
    usages = [line.usage for line in output if line.usage is not None]
    outcome.usage = {
        "prompt_tokens": sum(usage.prompt_tokens for usage in usages),
        "completion_tokens": sum(usage.completion_tokens for usage in usages),
        "total_tokens": sum(usage.total_tokens for usage in usages),
    }


def check_exactly_once(outcome: Outcome, expected: list[str], lines: list[ResultLine]) -> None:
    """Every expected custom_id appears exactly once, nothing else appears, and
    request ids are unique."""
    counts = Counter(line.custom_id for line in lines)
    duplicated = sorted(custom_id for custom_id, count in counts.items() if count > 1)
    missing = sorted(set(expected) - set(counts))
    unexpected = sorted(set(counts) - set(expected))
    outcome.check(not duplicated, f"custom_ids repeated: {duplicated[:10]}")
    outcome.check(not missing, f"custom_ids missing: {missing[:10]} ({len(missing)} total)")
    outcome.check(not unexpected, f"unexpected custom_ids: {unexpected[:10]}")
    request_ids = [line.request_id for line in lines]
    outcome.check(len(set(request_ids)) == len(request_ids), "request ids repeat across lines")
    outcome.check(
        all(request_id.startswith("batch_req_") for request_id in request_ids),
        "a line id does not start with batch_req_",
    )


def check_input_order(outcome: Outcome, expected: list[str], lines: list[ResultLine], what: str) -> None:
    """`lines` follow the order of `expected`."""
    position = {custom_id: index for index, custom_id in enumerate(expected)}
    order = [position[line.custom_id] for line in lines if line.custom_id in position]
    outcome.check(order == sorted(order), f"{what} lines are not in input order")


def check_completed_body(outcome: Outcome, line: ResultLine, served: str) -> None:
    """A 200 chat completion with token usage, answered by model `served`. vLLM names its first
    --served-model-name in every response, including those to a request for one of its aliases."""
    outcome.check(line.status_code == 200, f"{line.custom_id}: status {line.status_code}")
    outcome.check(line.body_object == "chat.completion", f"{line.custom_id}: body object {line.body_object}")
    outcome.check(line.body_model == served, f"{line.custom_id}: body model {line.body_model}, not {served}")
    outcome.check(bool(line.response_request_id), f"{line.custom_id}: empty response request_id")
    usage = line.usage
    outcome.check(usage is not None, f"{line.custom_id}: no usage in body")
    if usage is not None:
        outcome.check(
            usage.prompt_tokens > 0 and usage.completion_tokens > 0,
            f"{line.custom_id}: zero token usage {usage}",
        )
        outcome.check(
            usage.total_tokens == usage.prompt_tokens + usage.completion_tokens,
            f"{line.custom_id}: total_tokens is not prompt + completion",
        )


def run_to_completion(
    gateway: Gateway, outcome: Outcome, lines: list[str], ids: list[str], served: str
) -> list[ResultLine]:
    """Submit `lines`, wait for the batch, record it, and check that every line completed exactly once,
    answered by model `served`. Returns the output lines."""
    created = gateway.submit(lines)
    finished = gateway.finish(created.id)
    return check_all_completed(gateway, outcome, finished, ids, served)


def check_all_completed(
    gateway: Gateway, outcome: Outcome, finished: Batch, ids: list[str], served: str
) -> list[ResultLine]:
    """Record a finished batch and check that every line completed exactly once, answered by model
    `served`. Returns the output lines."""
    outcome.tenant = gateway.tenant
    record_batch(outcome, finished)
    output = gateway.lines(finished.output_file_id)
    errors = gateway.lines(finished.error_file_id)
    record_lines(outcome, output, errors)
    outcome.check(finished.status == "completed", f"status {finished.status}")
    outcome.check(
        outcome.request_counts == {"total": len(ids), "completed": len(ids), "failed": 0},
        f"request_counts {outcome.request_counts}",
    )
    outcome.check(not errors, f"{len(errors)} error file lines")
    check_exactly_once(outcome, ids, output)
    for line in output:
        check_completed_body(outcome, line, served)
    return output


def bulk(env: Env, outcome: Outcome) -> None:
    """A few hundred chat completions complete exactly once, in order."""
    settings = env.settings
    gateway = env.tenant()
    outcome.tenant = gateway.tenant
    ids = [f"bulk-{index:05d}" for index in range(settings.lines)]
    lines = [
        chat_line(custom_id, settings.model, f"Write one short sentence about the number {index}.", 32)
        for index, custom_id in enumerate(ids)
    ]
    created = gateway.submit(lines)
    outcome.check(created.status in {"validating", "in_progress"}, f"created as {created.status}")
    finished = gateway.finish(created.id)
    output = check_all_completed(gateway, outcome, finished, ids, settings.model)
    outcome.check([line.custom_id for line in output] == ids, "output lines are not in input order")
    outcome.check(finished.completed_at is not None, "completed_at is unset")


def rejected(env: Env, outcome: Outcome) -> None:
    """Lines the model server refuses fail; the others complete."""
    settings = env.settings
    gateway = env.tenant()
    outcome.tenant = gateway.tenant
    good = [f"good-{index:03d}" for index in range(20)]
    negative = [f"negative-max-tokens-{index:03d}" for index in range(5)]
    unknown = [f"unknown-model-{index:03d}" for index in range(5)]
    lines: list[str] = []
    ids: list[str] = []
    for index in range(len(good)):
        ids.append(good[index])
        lines.append(chat_line(good[index], settings.model, f"Name a color, number {index}.", 16))
        if index % 4 == 0:
            bad = negative[index // 4]
            ids.append(bad)
            lines.append(chat_line(bad, settings.model, "This request is invalid.", -5))
        if index % 4 == 2:
            bad = unknown[index // 4]
            ids.append(bad)
            lines.append(chat_line(bad, "no-such-model", "This model does not exist.", 16))

    created = gateway.submit(lines)
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    output = gateway.lines(finished.output_file_id)
    errors = gateway.lines(finished.error_file_id)
    record_lines(outcome, output, errors)

    outcome.check(finished.status == "completed", f"status {finished.status}")
    bad_count = len(negative) + len(unknown)
    outcome.check(
        outcome.request_counts == {"total": len(ids), "completed": len(good), "failed": bad_count},
        f"request_counts {outcome.request_counts}",
    )
    check_exactly_once(outcome, ids, output + errors)
    check_input_order(outcome, ids, output, "output")
    check_input_order(outcome, ids, errors, "error")
    by_id = {line.custom_id: line for line in output + errors}
    for custom_id in good:
        line = by_id.get(custom_id)
        if line is not None:
            check_completed_body(outcome, line, settings.model)
    for custom_id in negative + unknown:
        line = by_id.get(custom_id)
        if line is not None:
            refused = line.error_code is not None or (
                line.status_code is not None and 400 <= line.status_code < 500
            )
            outcome.check(refused, f"{custom_id}: not refused (status {line.status_code})")


def invalid_input(env: Env, outcome: Outcome) -> None:
    """Malformed and duplicate lines fail the batch with line errors."""
    settings = env.settings
    gateway = env.tenant()
    outcome.tenant = gateway.tenant
    lines = [
        chat_line("valid-1", settings.model, "Say hello.", 8),
        "this line is not JSON",
        chat_line("valid-1", settings.model, "Say hello again.", 8),
    ]
    created = gateway.submit(lines)
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    outcome.check(finished.status == "failed", f"status {finished.status}")
    outcome.check(finished.output_file_id is None, "a failed batch has an output file")
    found = [(error["code"], error["line"]) for error in outcome.batch_errors]
    outcome.check(
        found == [("invalid_json_line", 2), ("duplicate_custom_id", 3)],
        f"batch errors {found}",
    )


def cancel(env: Env, outcome: Outcome) -> None:
    """A batch cancelled mid-flight ends cancelled with partial output."""
    settings = env.settings
    gateway = env.tenant()
    outcome.tenant = gateway.tenant
    ids = [f"cancel-{index:05d}" for index in range(settings.cancel_lines)]
    lines = [
        chat_line(custom_id, settings.model, f"Tell a long story about the number {index}.", 2048, ignore_eos=True)
        for index, custom_id in enumerate(ids)
    ]
    created = gateway.submit(lines)
    in_progress_since: list[float] = []

    def progressed(batch: Batch) -> bool:
        if batch.status in TERMINAL:
            return True
        if batch.status != "in_progress":
            return False
        if not in_progress_since:
            in_progress_since.append(time.monotonic())
        counts = batch.request_counts
        if counts is not None and counts.completed > 0:
            return True
        return time.monotonic() - in_progress_since[0] >= settings.cancel_after

    running = gateway.wait(created.id, progressed, settings.batch_timeout)
    outcome.check(running.status == "in_progress", f"finished before cancel: {running.status}")
    cancelled = gateway.client.batches.cancel(created.id)
    outcome.check(cancelled.status in {"cancelling", "cancelled"}, f"cancel answered {cancelled.status}")
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    output = gateway.lines(finished.output_file_id)
    errors = gateway.lines(finished.error_file_id)
    record_lines(outcome, output, errors)

    outcome.check(finished.status == "cancelled", f"status {finished.status}")
    outcome.check(finished.cancelled_at is not None, "cancelled_at is unset")
    completed = [line for line in output if line.status_code == 200]
    outcome.check(0 < len(completed) < len(ids), f"{len(completed)} of {len(ids)} lines completed")
    outcome.check(
        outcome.request_counts.get("completed") == len(completed),
        f"request_counts {outcome.request_counts} but {len(completed)} completed lines",
    )
    seen = output + errors
    counts = Counter(line.custom_id for line in seen)
    outcome.check(all(count == 1 for count in counts.values()), "a custom_id appears twice")
    outcome.check(set(counts) <= set(ids), "unexpected custom_ids")
    check_input_order(outcome, ids, output, "output")
    check_input_order(outcome, ids, errors, "error")
    for line in completed:
        check_completed_body(outcome, line, settings.model)


def ancestors(span: Span, by_id: Mapping[str, Span]) -> list[Span]:
    """The exported ancestors of `span`, nearest first."""
    chain: list[Span] = []
    current = span
    while current.parent_id is not None and current.parent_id in by_id and len(chain) < 64:
        current = by_id[current.parent_id]
        chain.append(current)
    return chain


def trace(env: Env, outcome: Outcome) -> None:
    """One trace from the client's traceparent through every hop to vLLM."""
    settings = env.settings
    jaeger_url = required(settings.jaeger_url, "--jaeger-url")
    env.wait_idle(outcome)
    gateway = env.tenant()
    trace_id = secrets.token_hex(16)
    client_span = secrets.token_hex(8)
    lines, ids = fixed_lines("trace", settings.trace_lines, settings.model, 16)
    created = gateway.submit(
        lines, headers={"traceparent": f"00-{trace_id}-{client_span}-01", "tracestate": "e2e=1"}
    )
    finished = gateway.finish(created.id)
    output = check_all_completed(gateway, outcome, finished, ids, settings.model)
    line_ids = {line.request_id for line in output}
    outcome.measurements["trace_id"] = trace_id

    deadline = time.monotonic() + 120.0
    while True:
        spans = fetch_trace(jaeger_url, trace_id)
        services = {span.service for span in spans}
        model_spans = [span for span in spans if span.service == "vllm" and span.operation == "llm_request"]
        if (set(TRACE_SERVICES) <= services and len(model_spans) >= len(ids)) or time.monotonic() >= deadline:
            break
        time.sleep(5.0)

    by_id = {span.span_id: span for span in spans}
    outcome.measurements["spans_by_service"] = dict(sorted(Counter(span.service for span in spans).items()))
    outcome.measurements["operations"] = sorted({f"{span.service} {span.operation}" for span in spans})
    outcome.check(
        set(TRACE_SERVICES) <= services, f"services in the trace {sorted(services)}, missing some of {TRACE_SERVICES}"
    )
    api = [span for span in spans if span.service == "batch-gateway-api" and span.operation == "POST /v1/batches"]
    outcome.check(len(api) == 1, f"{len(api)} POST /v1/batches spans")
    outcome.check(
        all(span.parent_id == client_span for span in api), "the create span is not a child of the client span"
    )
    api_ids = {span.span_id for span in api}
    runs = [span for span in spans if span.operation == "process-batch"]
    outcome.check(bool(runs), "no process-batch span")
    outcome.check(all(span.parent_id in api_ids for span in runs), "a process-batch span is not a child of the create span")
    run_ids = {span.span_id for span in runs}
    dispatches = [span for span in spans if span.service == "batch-gateway-worker" and span.operation == "dispatch"]
    outcome.check(bool(dispatches), "no dispatch span")
    outcome.check(all(span.parent_id in run_ids for span in dispatches), "a dispatch span is not a child of process-batch")
    dispatch_ids = {span.span_id for span in dispatches}
    attempts = [span for span in spans if span.service == "llm-d-async" and span.operation == "process-request"]
    outcome.check(
        all(span.parent_id in dispatch_ids for span in attempts), "a process-request span is not a child of a dispatch span"
    )
    attempted = {span.tags.get("gen_ai.request.id") for span in attempts}
    outcome.check(line_ids <= attempted, f"lines without a process-request span: {sorted(line_ids - attempted)[:5]}")
    outcome.check(len(model_spans) >= len(ids), f"{len(model_spans)} llm_request spans for {len(ids)} lines")
    expected_path = ["llm-d-router/epp", "llm-d-async", "batch-gateway-worker", "batch-gateway-api"]
    for span in model_spans:
        chain = ancestors(span, by_id)
        path: list[str] = []
        for ancestor in chain:
            if not path or path[-1] != ancestor.service:
                path.append(ancestor.service)
        outcome.check(
            [service for service in path if service in expected_path] == expected_path,
            f"llm_request {span.span_id} ancestry {path}",
        )
        outcome.check(
            bool(chain) and chain[-1].parent_id == client_span,
            f"llm_request {span.span_id} does not reach the client span",
        )


def path(env: Env, outcome: Outcome) -> None:
    """Every line went through the endpoint picker with the tenant as fairness ID and the batch objective."""
    settings = env.settings
    env.wait_idle(outcome)
    gateway = env.tenant()
    lines, ids = fixed_lines("path", 8, settings.model, 16)
    before = env.epp()
    run_to_completion(gateway, outcome, lines, ids, settings.model)
    after = env.epp()
    tenant = gateway.tenant
    requests = delta(before, after, "llm_d_epp_request_total", fairness_id=tenant, priority=BATCH_PRIORITY)
    resolved = delta(before, after, "llm_d_epp_fairness_id_resolved_total", fairness_id=tenant, source="header")
    dispatched = delta(before, after, FLOW_OUTCOMES, outcome="Dispatched", priority=BATCH_PRIORITY)
    other_priorities = delta(before, after, "llm_d_epp_request_total", fairness_id=tenant) - requests
    outcome.measurements.update(
        {
            "epp_requests_for_tenant_at_batch_priority": requests,
            "epp_fairness_ids_from_header": resolved,
            "flow_control_dispatched_at_batch_priority": dispatched,
            "epp_requests_for_tenant_at_other_priorities": other_priorities,
        }
    )
    outcome.check(requests >= len(ids), f"the endpoint picker scheduled {requests:.0f} of {len(ids)} lines")
    outcome.check(resolved >= len(ids), f"{resolved:.0f} fairness IDs resolved from the header")
    outcome.check(dispatched >= len(ids), f"flow control dispatched {dispatched:.0f} batch-priority requests")
    outcome.check(other_priorities == 0, f"{other_priorities:.0f} of the tenant's requests had another priority")


def saturation(env: Env, outcome: Outcome) -> None:
    """A saturated pool queues lines in the endpoint picker instead of rejecting them."""
    settings = env.settings
    env.wait_idle(outcome)
    gateway = env.tenant()
    tenant = gateway.tenant
    lines, ids = fixed_lines("saturation", settings.saturation_lines, settings.model, 64)
    before = env.epp()
    async_before = env.llm_d_async()
    probes: dict[str, Callable[[Metrics], float]] = {
        "queued": lambda metrics: metrics.total(QUEUE_SIZE, fairness_id=tenant, priority=BATCH_PRIORITY),
        "saturation": lambda metrics: metrics.highest(SATURATION),
    }
    with Watch(env.epp_url(), probes) as watch:
        run_to_completion(gateway, outcome, lines, ids, settings.model)
    after = env.epp()
    shed = after.outcomes(FLOW_OUTCOMES, ("Rejected", "Evicted"), priority=BATCH_PRIORITY) - before.outcomes(
        FLOW_OUTCOMES, ("Rejected", "Evicted"), priority=BATCH_PRIORITY
    )
    outcome.measurements.update(
        {
            "highest_queued": watch.highest["queued"],
            "highest_pool_saturation": watch.highest["saturation"],
            "scrapes": watch.scrapes,
            "scrape_errors": watch.errors,
            "rejected_or_evicted": shed,
            "mean_queue_wait_seconds": mean_queue_wait(before, after, fairness_id=tenant, outcome="Dispatched"),
            "llm_d_async_counters": counter_deltas(async_before, env.llm_d_async(), "llm_d_async"),
        }
    )
    outcome.check(watch.highest["queued"] > 0, "no line was ever queued in the endpoint picker")
    outcome.check(watch.highest["saturation"] >= 1.0, f"pool saturation peaked at {watch.highest['saturation']}")
    outcome.check(shed == 0, f"{shed:.0f} batch-priority requests were rejected or evicted")


@dataclass(frozen=True)
class Contest:
    """Two tenants' batches in one priority band: a large one, then a small one once the large one is
    queued in the endpoint picker."""

    large: list[ResultLine]
    small: list[ResultLine]
    large_wait: float | None
    small_wait: float | None

    def large_after_small(self) -> float:
        """Share of the large batch's lines that reached vLLM after the small batch's last line did.
        vLLM's `created` has one-second resolution; lines in the same second count as before."""
        small_last = max((line.created or 0 for line in self.small), default=0)
        after = [line for line in self.large if (line.created or 0) > small_last]
        return len(after) / len(self.large) if self.large else 0.0

    def wait_ratio(self) -> float | None:
        """Mean queue wait of the small batch's lines over the large batch's."""
        if self.large_wait is None or self.small_wait is None or self.large_wait == 0:
            return None
        return self.small_wait / self.large_wait


@dataclass(frozen=True)
class ContestSize:
    """Lines of each batch of a contest, and the large batch's lines queued before the small one is sent."""

    large: int
    small: int
    backlog: int


def contest(env: Env, outcome: Outcome, model: str, label: str, size: ContestSize) -> Contest:
    """Run a large and a small batch of two tenants with `model`, checking both complete."""
    settings = env.settings
    env.wait_idle(outcome)
    large_tenant = env.tenant()
    small_tenant = env.tenant()
    large_lines, large_ids = fixed_lines(f"{label}-large", size.large, model, 64)
    small_lines, small_ids = fixed_lines(f"{label}-small", size.small, model, 64)
    before = env.epp()
    large = large_tenant.submit(large_lines)
    deadline = time.monotonic() + 300.0
    while env.epp().total(QUEUE_SIZE, fairness_id=large_tenant.tenant) < size.backlog:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"{label}: the large batch never had {size.backlog} lines queued")
        time.sleep(0.5)
    small = small_tenant.submit(small_lines)
    small_done = small_tenant.finish(small.id)
    large_done = large_tenant.finish(large.id)
    after = env.epp()
    large_outcome = Outcome(name=f"{label}-large")
    small_outcome = Outcome(name=f"{label}-small")
    large_output = check_all_completed(large_tenant, large_outcome, large_done, large_ids, settings.model)
    small_output = check_all_completed(small_tenant, small_outcome, small_done, small_ids, settings.model)
    for part in (large_outcome, small_outcome):
        for failure in part.failures:
            outcome.check(False, f"{part.name}: {failure}")
    outcome.measurements[f"{label}_batches"] = {
        "large": asdict(large_outcome),
        "small": asdict(small_outcome),
    }
    return Contest(
        large=large_output,
        small=small_output,
        large_wait=mean_queue_wait(before, after, fairness_id=large_tenant.tenant, outcome="Dispatched"),
        small_wait=mean_queue_wait(before, after, fairness_id=small_tenant.tenant, outcome="Dispatched"),
    )


def fairness(env: Env, outcome: Outcome) -> None:
    """Round-robin fairness serves a late small batch interleaved with a large one; the global-strict
    control serves it after."""
    settings = env.settings
    rate = env.throughput(outcome, 64)
    small = rate.lines_for(settings.fairness_small_seconds)
    large = min(rate.lines_for(settings.fairness_large_seconds), settings.async_concurrency - small)
    size = ContestSize(large=large, small=small, backlog=large // 2)
    round_robin = contest(env, outcome, settings.model, "round-robin", size)
    strict = contest(env, outcome, STRICT_MODEL, "global-strict", size)
    measured = {
        "size": asdict(size),
        "round_robin_large_after_small": round(round_robin.large_after_small(), 3),
        "global_strict_large_after_small": round(strict.large_after_small(), 3),
        "round_robin_queue_wait_seconds": {"large": round_robin.large_wait, "small": round_robin.small_wait},
        "global_strict_queue_wait_seconds": {"large": strict.large_wait, "small": strict.small_wait},
        "round_robin_wait_ratio": round_robin.wait_ratio(),
        "global_strict_wait_ratio": strict.wait_ratio(),
        "tolerance": (
            f"the large batch is {settings.fairness_large_seconds:g}s and the small one "
            f"{settings.fairness_small_seconds:g}s of the pool's measured {rate.lines_per_second():.1f} lines/s, "
            f"together at most the llm-d-async concurrency of {settings.async_concurrency} so every line of "
            "both waits in the endpoint picker rather than in llm-d-async's earliest-deadline queue; the small "
            f"one is sent once {size.backlog} large lines are queued. large_after_small is the share "
            "of the large batch's lines that reached vLLM after the small batch's last line; vLLM stamps "
            "`created` in whole seconds and ties count as before. Round-robin must reach "
            f"{settings.fairness_round_robin_min}, global-strict must stay at or under "
            f"{settings.fairness_strict_max}, and the small-over-large queue wait ratio must be lower under "
            "round-robin. The small batch arrives a few seconds after the large one is queued (upload, claim, "
            "ingest, llm-d-async poll), so some large lines always go first."
        ),
    }
    outcome.measurements.update(measured)
    outcome.check(
        round_robin.large_after_small() >= settings.fairness_round_robin_min,
        f"round-robin: only {round_robin.large_after_small():.2f} of the large batch ran after the small one",
    )
    outcome.check(
        strict.large_after_small() <= settings.fairness_strict_max,
        f"global-strict: {strict.large_after_small():.2f} of the large batch ran after the small one",
    )
    rr_ratio = round_robin.wait_ratio()
    strict_ratio = strict.wait_ratio()
    outcome.check(
        rr_ratio is not None and strict_ratio is not None and rr_ratio < strict_ratio,
        f"small-over-large queue wait ratio: round-robin {rr_ratio}, global-strict {strict_ratio}",
    )


def inference_client(settings: Settings) -> openai.OpenAI:
    """A client of the inference gateway that names the interactive objective."""
    url = required(settings.inference_url, "--inference-url")
    return openai.OpenAI(
        base_url=f"{url.rstrip('/')}/v1",
        api_key="e2e",
        default_headers={OBJECTIVE_HEADER: "interactive"},
        max_retries=0,
        timeout=600.0,
    )


def interactive(client: openai.OpenAI, model: str, index: int, max_tokens: int) -> None:
    """One interactive chat completion that generates exactly `max_tokens` tokens."""
    client.chat.completions.create(
        model=model,
        messages=[{"role": "user", "content": f"Count upwards from {index}."}],
        max_tokens=max_tokens,
        temperature=0,
        extra_body={"ignore_eos": True},
    )


def measure_throughput(env: Env, max_tokens: int) -> Throughput:
    """Send --throughput-requests interactive requests of `max_tokens` tokens at once and time them.
    The endpoint picker must queue some of them, so the pool ran saturated; otherwise ValueError."""
    settings = env.settings
    count = settings.throughput_requests
    client = inference_client(settings)
    probes: dict[str, Callable[[Metrics], float]] = {
        "queued": lambda metrics: metrics.total(QUEUE_SIZE, priority=INTERACTIVE_PRIORITY),
    }
    try:
        with Watch(env.epp_url(), probes) as watch, ThreadPoolExecutor(max_workers=count) as pool:
            started = time.monotonic()
            list(pool.map(lambda index: interactive(client, settings.model, index, max_tokens), range(count)))
            seconds = time.monotonic() - started
    finally:
        client.close()
    if watch.highest["queued"] <= 0:
        raise ValueError(f"{count} concurrent requests never queued in the endpoint picker; raise --throughput-requests")
    return Throughput(
        max_tokens=max_tokens, requests=count, seconds=round(seconds, 3), highest_queued=watch.highest["queued"]
    )


def interactive_latencies(env: Env, count: int, on_each: Callable[[], None] | None = None) -> list[float]:
    """Send `count` interactive chat completions to the inference gateway one at a time and return
    their latencies in seconds."""
    settings = env.settings
    client = inference_client(settings)
    latencies: list[float] = []
    try:
        for index in range(count):
            started = time.monotonic()
            interactive(client, settings.model, index, 64)
            latencies.append(time.monotonic() - started)
            if on_each is not None:
                on_each()
    finally:
        client.close()
    return latencies


def p95(values: list[float]) -> float:
    """95th percentile, nearest rank."""
    ordered = sorted(values)
    return ordered[max(0, -(-95 * len(ordered) // 100) - 1)]


def priority(env: Env, outcome: Outcome) -> None:
    """Interactive requests are served ahead of the queued lines of a saturating batch."""
    settings = env.settings
    rate = env.throughput(outcome, 64)
    env.wait_idle(outcome)
    baseline = interactive_latencies(env, 4)
    baseline_median = statistics.median(baseline)
    window = settings.priority_requests * settings.priority_factor * baseline_median
    batch_lines = PRIORITY_BACKLOG + rate.lines_for(PRIORITY_MARGIN * window)
    gateway = env.tenant()
    tenant = gateway.tenant
    lines, ids = fixed_lines("priority", batch_lines, settings.model, 64)
    created = gateway.submit(lines)
    deadline = time.monotonic() + 300.0
    while env.epp().total(QUEUE_SIZE, fairness_id=tenant, priority=BATCH_PRIORITY) < PRIORITY_BACKLOG:
        if time.monotonic() >= deadline:
            raise TimeoutError(f"the batch never had {PRIORITY_BACKLOG} lines queued in the endpoint picker")
        time.sleep(0.5)

    backlog: list[float] = []

    def sample_backlog() -> None:
        backlog.append(env.epp().total(QUEUE_SIZE, fairness_id=tenant, priority=BATCH_PRIORITY))

    before = env.epp()
    latencies = interactive_latencies(env, settings.priority_requests, sample_backlog)
    after = env.epp()
    finished = gateway.finish(created.id)
    check_all_completed(gateway, outcome, finished, ids, settings.model)

    interactive_p95 = p95(latencies)
    batch_wait = mean_queue_wait(before, after, fairness_id=tenant, outcome="Dispatched")
    interactive_wait = mean_queue_wait(before, after, priority=INTERACTIVE_PRIORITY, outcome="Dispatched")
    served = delta(before, after, "llm_d_epp_request_total", priority=INTERACTIVE_PRIORITY)
    outcome.measurements.update(
        {
            "batch_lines": batch_lines,
            "idle_latencies_seconds": [round(value, 3) for value in baseline],
            "loaded_latencies_seconds": [round(value, 3) for value in latencies],
            "batch_lines_queued_after_each_request": backlog,
            "interactive_p95_seconds": round(interactive_p95, 3),
            "idle_median_seconds": round(baseline_median, 3),
            "batch_mean_queue_wait_seconds": batch_wait,
            "interactive_mean_queue_wait_seconds": interactive_wait,
            "interactive_requests_at_priority_100": served,
            "tolerance": (
                f"the batch is {PRIORITY_BACKLOG} lines plus {PRIORITY_MARGIN:g}x what the pool serves at its "
                f"measured {rate.lines_per_second():.1f} lines/s in {window:.1f}s, the time "
                f"{settings.priority_requests} requests take at {settings.priority_factor:g}x the idle median, "
                "and must still have lines queued after every interactive request. Loaded p95 within "
                f"{settings.priority_factor:g}x the idle median: an interactive request still waits for one "
                "running batch line to finish, and decodes alongside the others"
            ),
        }
    )
    outcome.check(
        bool(backlog) and min(backlog) > 0,
        f"the batch backlog of {batch_lines} lines drained during the interactive requests",
    )
    outcome.check(served >= len(latencies), f"{served:.0f} requests scheduled at priority 100")
    outcome.check(
        interactive_p95 <= settings.priority_factor * baseline_median,
        f"interactive p95 {interactive_p95:.2f}s against an idle median of {baseline_median:.2f}s",
    )
    outcome.check(
        batch_wait is not None and interactive_p95 < batch_wait,
        f"interactive p95 {interactive_p95:.2f}s is not under the batch lines' mean queue wait {batch_wait}",
    )


def ttl_retry(env: Env, outcome: Outcome) -> None:
    """Lines whose endpoint picker queue TTL expires are retried by llm-d-async and still complete."""
    settings = env.settings
    rate = env.throughput(outcome, 128)
    count = rate.lines_for(settings.ttl_retry_seconds)
    env.wait_idle(outcome)
    gateway = env.tenant()
    lines, ids = fixed_lines("ttl", count, TTL_MODEL, 128)
    before = env.epp()
    async_before = env.llm_d_async()
    run_to_completion(gateway, outcome, lines, ids, settings.model)
    after = env.epp()
    expired = delta(before, after, FLOW_OUTCOMES, outcome="EvictedTTL", priority=TTL_PRIORITY)
    outcome.measurements.update(
        {
            "lines": count,
            "ttl_expired_in_queue": expired,
            "dispatched": delta(before, after, FLOW_OUTCOMES, outcome="Dispatched", priority=TTL_PRIORITY),
            "llm_d_async_counters": counter_deltas(async_before, env.llm_d_async(), "llm_d_async"),
            "tolerance": (
                f"the batch is {settings.ttl_retry_seconds:g}s of the pool's measured "
                f"{rate.lines_per_second():.1f} lines/s against a {settings.queue_ttl:g}s queue TTL; passes "
                "when the endpoint picker evicted at least one line for TTL and every line still completed"
            ),
        }
    )
    outcome.check(expired > 0, f"none of {count} lines outlived the {settings.queue_ttl:g}s queue TTL")


def ttl_expire(env: Env, outcome: Outcome) -> None:
    """A batch whose completion window ends while its lines wait out queue TTLs ends expired, with
    every line in exactly one file."""
    settings = env.settings
    rate = env.throughput(outcome, 128)
    window = window_seconds(settings.ttl_window)
    count = rate.lines_for(TTL_EXPIRE_MARGIN * window)
    env.wait_idle(outcome)
    gateway = env.tenant()
    outcome.tenant = gateway.tenant
    lines, ids = fixed_lines("expire", count, TTL_MODEL, 128)
    created = gateway.submit(lines, window=settings.ttl_window)
    finished = gateway.finish(created.id)
    record_batch(outcome, finished)
    output = gateway.lines(finished.output_file_id)
    errors = gateway.lines(finished.error_file_id)
    record_lines(outcome, output, errors)
    completed = [line for line in output if line.status_code == 200]
    unfinished = [line for line in output if line.status_code != 200]
    outcome.measurements.update(
        {
            "lines": count,
            "completed": len(completed),
            "unfinished_responses": dict(Counter(str(line.status_code) for line in unfinished)),
            "expired_errors": len([line for line in errors if line.error_code == "batch_expired"]),
            "tolerance": (
                f"the batch is {TTL_EXPIRE_MARGIN:g}x what the pool serves at its measured "
                f"{rate.lines_per_second():.1f} lines/s in the {window}s window; passes only when lines were "
                "still unfinished at expiry. How many finish depends on vLLM throughput and retry timing"
            ),
        }
    )
    outcome.check(finished.status == "expired", f"status {finished.status}")
    outcome.check(finished.expired_at is not None, "expired_at is unset")
    check_exactly_once(outcome, ids, output + errors)
    outcome.check(
        outcome.request_counts
        == {"total": len(ids), "completed": len(completed), "failed": len(ids) - len(completed)},
        f"request_counts {outcome.request_counts} with {len(completed)} completed lines",
    )
    outcome.check(len(completed) < len(ids), f"all {count} lines finished inside the {window}s window")
    outcome.check(
        all(line.error_code == "batch_expired" for line in errors),
        f"error codes {outcome.error_codes}",
    )
    outcome.check(
        all(line.status_code in {429, 503} for line in unfinished),
        f"unfinished response statuses {outcome.measurements['unfinished_responses']}",
    )
    for line in completed:
        check_completed_body(outcome, line, settings.model)


def run_media(env: Env, outcome: Outcome, gateway: Gateway, lines: list[str]) -> dict[str, media.MediaResult]:
    """Run a one-hour transcription batch over `lines`, record it, check that no signature of a signed URL
    comes back, and return its output and error lines by custom_id."""
    outcome.tenant = gateway.tenant
    finished = gateway.finish(gateway.submit(lines, window="1h", endpoint=media.ENDPOINT).id)
    record_batch(outcome, finished)
    files = [file_id for file_id in (finished.output_file_id, finished.error_file_id) if file_id is not None]
    text = "".join(gateway.client.files.content(file_id).text for file_id in files)
    exposed = text + finished.model_dump_json()
    outcome.check(
        not any(signature in exposed for signature in env.signatures), "a signed URL is in the batch or its files"
    )
    return media.parse_results(text)


def check_transcribed(outcome: Outcome, results: Mapping[str, media.MediaResult], custom_id: str) -> None:
    """Line `custom_id` holds the words of the recording."""
    result = results.get(custom_id)
    outcome.check(
        result is not None and result.status_code == 200 and media.CLIP_WORDS in result.text.lower(),
        f"{custom_id}: {result}",
    )


def check_refused(
    outcome: Outcome, results: Mapping[str, media.MediaResult], custom_id: str, code: str, message: str
) -> None:
    """Line `custom_id` failed with `code` and a message holding `message`."""
    result = results.get(custom_id)
    outcome.check(
        result is not None and result.error_code == code and message in result.error_message,
        f"{custom_id}: {result}",
    )


def check_counts(outcome: Outcome, completed: int, failed: int) -> None:
    """The batch completed with these counts."""
    outcome.check(outcome.status == "completed", f"status {outcome.status}")
    expected = {"total": completed + failed, "completed": completed, "failed": failed}
    outcome.check(outcome.request_counts == expected, f"request_counts {outcome.request_counts}")


def media_lines(env: Env, outcome: Outcome) -> None:
    """Stored and inline recordings are transcribed; unusable signed URLs fail their lines alone."""
    model = env.settings.model
    gateway = env.tenant()
    own = f"s3://{env.settings.files_bucket}/{env.upload_clip(gateway)}"
    signed = env.signed(media.unreal_url(86_400))
    lines = [
        media.line("own-file", model, own),
        media.line("data-url", model, media.data_url(env.clip())),
        media.line("short", model, env.signed(media.unreal_url(600))),
        media.line("no-provider", NO_PROVIDER_MODEL, signed),
        media.line("unrouted", "e2e-unrouted", signed),
    ]
    results = run_media(env, outcome, gateway, lines)
    check_counts(outcome, completed=2, failed=3)
    check_transcribed(outcome, results, "own-file")
    check_transcribed(outcome, results, "data-url")
    check_refused(outcome, results, "short", "invalid_request_error", "expires before the batch deadline")
    check_refused(outcome, results, "no-provider", "invalid_request_error", "has no provider")
    check_refused(outcome, results, "unrouted", "model_not_found", "e2e-unrouted")


def media_rejected(env: Env, outcome: Outcome) -> None:
    """A reference outside the tenant's folder or the host list fails the batch and names the line."""
    settings = env.settings
    gateway, other = env.tenant(), env.tenant()
    bucket = f"s3://{settings.files_bucket}"
    own, foreign = env.upload_clip(gateway), env.upload_clip(other)
    folder = own.split("/")[0]
    host = env.signed(media.unreal_url(86_400)).replace(media.GCS_HOST, "storage.example.com")
    for name, reference, message in (
        ("another tenant", f"{bucket}/{foreign}", "outside this tenant's files"),
        ("path traversal", f"{bucket}/{folder}/../{foreign}", "relative path segment"),
        ("another host", host, "gcs_signed_url_hosts"),
    ):
        lines = [media.line("own", settings.model, f"{bucket}/{own}"), media.line("bad", settings.model, reference)]
        results = run_media(env, outcome, gateway, lines)
        outcome.check(outcome.status == "failed", f"{name}: status {outcome.status}")
        outcome.check(not results, f"{name}: a failed batch has results")
        found = [(error["code"], error["line"]) for error in outcome.batch_errors]
        outcome.check(found == [("invalid_media", 2)], f"{name}: batch errors {found}")
        outcome.check(
            all(message in str(error["message"]) for error in outcome.batch_errors),
            f"{name}: {outcome.batch_errors}",
        )
    results = run_media(env, outcome, other, [media.line("owner", settings.model, f"{bucket}/{foreign}")])
    check_counts(outcome, completed=1, failed=0)
    check_transcribed(outcome, results, "owner")


def media_gcs(env: Env, outcome: Outcome) -> None:
    """A real signed GCS URL is transcribed; one of a missing object fails alone."""
    settings = env.settings
    signer = media.Signer(
        bucket=required(settings.gcs_bucket, "--gcs-bucket"),
        service_account=required(settings.gcs_service_account, "--gcs-service-account"),
    )
    signer.upload("clip.wav", env.clip())
    lines = [
        media.line("signed", settings.model, env.signed(signer.url("clip.wav", 21_600))),
        media.line("missing", settings.model, env.signed(signer.url("missing.wav", 21_600))),
    ]
    results = run_media(env, outcome, env.tenant(), lines)
    check_counts(outcome, completed=1, failed=1)
    check_transcribed(outcome, results, "signed")
    missing = results.get("missing")
    outcome.check(missing is not None and missing.error_code is not None, f"missing: {missing}")


def window_seconds(window: str) -> int:
    """Seconds of a completion window such as `30s` or `1h30m`, or ValueError."""
    if re.fullmatch(r"(?:\d+[hms])+", window) is None:
        raise ValueError(f"completion window {window!r} is not a sequence of <n>h, <n>m and <n>s")
    units = {"h": 3600, "m": 60, "s": 1}
    return sum(int(count) * units[unit] for count, unit in re.findall(r"(\d+)([hms])", window))


RUNNERS: dict[str, Callable[[Env, Outcome], None]] = {
    "bulk": bulk,
    "rejected": rejected,
    "invalid-input": invalid_input,
    "cancel": cancel,
    "trace": trace,
    "path": path,
    "saturation": saturation,
    "fairness": fairness,
    "priority": priority,
    "ttl-retry": ttl_retry,
    "ttl-expire": ttl_expire,
    "media": media_lines,
    "media-rejected": media_rejected,
    "media-gcs": media_gcs,
}


def run_scenario(env: Env, name: str) -> Outcome:
    """Run one scenario, turning exceptions into failures."""
    outcome = Outcome(name=name)
    started = time.monotonic()
    try:
        RUNNERS[name](env, outcome)
    except (openai.OpenAIError, OSError, TimeoutError, ValueError, KeyError) as error:
        outcome.check(False, f"{type(error).__name__}: {error}")
    outcome.wall_seconds = round(time.monotonic() - started, 3)
    return outcome


def parse_args(argv: list[str]) -> Settings:
    """Parse the command line."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", required=True, help="gateway base URL, without /v1")
    parser.add_argument("--tenant-header", default="x-tenant-id")
    parser.add_argument(
        "--proxy-token-header",
        default="x-gateway-token",
        help="header carrying the proxy token read from E2E_PROXY_TOKEN, when set",
    )
    parser.add_argument("--model", default="Qwen/Qwen2.5-32B-Instruct")
    parser.add_argument("--lines", type=int, default=300, help="lines of the bulk batch")
    parser.add_argument("--cancel-lines", type=int, default=400, help="lines of the cancelled batch")
    parser.add_argument(
        "--cancel-after",
        type=float,
        default=30.0,
        help="seconds in_progress before cancelling when request_counts show no progress",
    )
    parser.add_argument("--report", type=Path, default=Path("report.json"))
    parser.add_argument("--batch-timeout", type=float, default=1800.0, help="seconds per batch")
    parser.add_argument("--poll-interval", type=float, default=1.0)
    parser.add_argument("--pass-through-header", default="x-e2e-pass-through")
    parser.add_argument(
        "--scenario",
        action="append",
        choices=SCENARIOS,
        help="repeatable; default every scenario of the variant, the gateway ones first",
    )
    parser.add_argument("--variant", choices=VARIANTS, default="direct")
    parser.add_argument("--jaeger-url", help="Jaeger query base URL")
    parser.add_argument("--epp-metrics-url", help="endpoint picker /metrics URL")
    parser.add_argument("--inference-url", help="inference gateway base URL, without /v1")
    parser.add_argument("--async-metrics-url", help="llm-d-async /metrics URL")
    parser.add_argument("--idle-timeout", type=float, default=900.0, help="seconds to wait for an idle pool")
    parser.add_argument(
        "--throughput-requests",
        type=int,
        default=64,
        help="concurrent interactive requests of the probe that measures the pool's throughput, well above its slots",
    )
    parser.add_argument(
        "--async-concurrency", type=int, default=256, help="llm-d-async --concurrency of the deployed manifests"
    )
    parser.add_argument("--trace-lines", type=int, default=4)
    parser.add_argument("--saturation-lines", type=int, default=200)
    parser.add_argument(
        "--fairness-large-seconds", type=float, default=30.0, help="seconds of measured pool throughput in the large batch"
    )
    parser.add_argument(
        "--fairness-small-seconds", type=float, default=3.0, help="seconds of measured pool throughput in the small batch"
    )
    parser.add_argument("--fairness-round-robin-min", type=float, default=0.5)
    parser.add_argument("--fairness-strict-max", type=float, default=0.25)
    parser.add_argument("--priority-requests", type=int, default=12)
    parser.add_argument("--priority-factor", type=float, default=3.0)
    parser.add_argument(
        "--queue-ttl", type=float, default=5.0, help="queue TTL of the batch-ttl objective's band, in seconds"
    )
    parser.add_argument(
        "--ttl-retry-seconds", type=float, default=15.0, help="seconds of measured pool throughput in the ttl-retry batch"
    )
    parser.add_argument("--ttl-window", default="30s", help="completion window of the ttl-expire batch")
    parser.add_argument("--files-bucket", default="batch-files", help="S3 bucket of the gateway's files store")
    parser.add_argument("--gcs-bucket", help="GCS bucket the media-gcs scenario uploads to")
    parser.add_argument("--gcs-service-account", help="service account media-gcs signs as; it must read the bucket")
    parser.add_argument(
        "--signatures", type=Path, help="write the signatures of the signed URLs used here, to search logs for"
    )
    args = parser.parse_args(argv)
    variant = str(args.variant)
    default: tuple[str, ...] = BASE_SCENARIOS
    if variant == "gateway":
        default = GATEWAY_SCENARIOS + BASE_SCENARIOS
    elif variant == "audio":
        default = AUDIO_SCENARIOS + (GCS_SCENARIOS if args.gcs_bucket else ())
    return Settings(
        base_url=str(args.base_url),
        tenant_header=str(args.tenant_header),
        proxy_token_header=str(args.proxy_token_header),
        proxy_token=os.environ.get("E2E_PROXY_TOKEN") or None,
        model=str(args.model),
        lines=int(args.lines),
        cancel_lines=int(args.cancel_lines),
        report=Path(args.report),
        batch_timeout=float(args.batch_timeout),
        poll_interval=float(args.poll_interval),
        pass_through_header=str(args.pass_through_header),
        cancel_after=float(args.cancel_after),
        scenarios=tuple(args.scenario) if args.scenario else default,
        variant=variant,
        jaeger_url=optional_str(args.jaeger_url),
        epp_metrics_url=optional_str(args.epp_metrics_url),
        inference_url=optional_str(args.inference_url),
        async_metrics_url=optional_str(args.async_metrics_url),
        idle_timeout=float(args.idle_timeout),
        throughput_requests=int(args.throughput_requests),
        async_concurrency=int(args.async_concurrency),
        trace_lines=int(args.trace_lines),
        saturation_lines=int(args.saturation_lines),
        fairness_large_seconds=float(args.fairness_large_seconds),
        fairness_small_seconds=float(args.fairness_small_seconds),
        fairness_round_robin_min=float(args.fairness_round_robin_min),
        fairness_strict_max=float(args.fairness_strict_max),
        priority_requests=int(args.priority_requests),
        priority_factor=float(args.priority_factor),
        queue_ttl=float(args.queue_ttl),
        ttl_retry_seconds=float(args.ttl_retry_seconds),
        ttl_window=str(args.ttl_window),
        files_bucket=str(args.files_bucket),
        gcs_bucket=optional_str(args.gcs_bucket),
        gcs_service_account=optional_str(args.gcs_service_account),
        signatures=Path(args.signatures) if args.signatures else None,
    )


def main(argv: list[str]) -> int:
    """Run the scenarios, write the report, return the exit status."""
    settings = parse_args(argv)
    started_at = datetime.now(UTC).isoformat()
    started = time.monotonic()
    env = Env(settings)
    try:
        outcomes = [run_scenario(env, name) for name in settings.scenarios]
    finally:
        env.close()
    if settings.signatures is not None:
        settings.signatures.write_text("".join(f"{signature}\n" for signature in env.signatures))
    report = {
        "base_url": settings.base_url,
        "variant": settings.variant,
        "model": settings.model,
        "started_at": started_at,
        "wall_seconds": round(time.monotonic() - started, 3),
        "passed": all(outcome.passed for outcome in outcomes),
        "scenarios": [asdict(outcome) for outcome in outcomes],
    }
    settings.report.parent.mkdir(parents=True, exist_ok=True)
    settings.report.write_text(json.dumps(report, indent=2) + "\n")
    for outcome in outcomes:
        verdict = "PASS" if outcome.passed else "FAIL"
        print(f"{verdict} {outcome.name} {outcome.status} {outcome.wall_seconds}s {outcome.request_counts}")
        for failure in outcome.failures[:20]:
            print(f"    {failure}")
    print(f"report: {settings.report}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
