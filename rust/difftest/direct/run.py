# /// script
# requires-python = ">=3.11"
# dependencies = ["psycopg[binary]>=3.2,<4", "pyyaml>=6,<7"]
# ///
"""Differential direct-dispatch tests through real Go/Rust HTTP APIs and workers.

No mock gateway, copied dispatch algorithm, Redis, EPP, GPU or global secret mount.
Each run creates isolated databases and owns/joins every process and server thread.
Raw observations and normalized comparisons are retained even on failure.
"""
from __future__ import annotations

import argparse
import copy
from contextlib import ExitStack
import gzip
import http.client as http_client
import json
import os
from pathlib import Path
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import uuid
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit, urlunsplit

import psycopg
from psycopg import sql
import yaml

SUCCESS = {"id": "fixture", "choices": [{"message": {"content": "done"}}],
           "usage": {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}}
TERMINAL = {"completed", "failed", "expired", "cancelled"}


def require(ok, message):
    if not ok:
        raise AssertionError(message)


def wait_for(predicate, description, timeout=30):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        value = predicate()
        if value:
            return value
        time.sleep(.025)
    raise AssertionError(f"timed out: {description}")


def port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def http(base, method, path, body=None, headers=None):
    parsed = urlsplit(base)
    connection = http_client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
    try:
        connection.request(method, path, body, headers or {})
        response = connection.getresponse()
        return response.status, response.read()
    finally:
        connection.close()


class Backend:
    """Scripted real HTTP target. Each prompt has an independent attempt sequence."""
    def __init__(self, tls=None, client_cert=False):
        self.lock = threading.Lock()
        self.scripts = {}
        self.calls = []
        self.connections = set()
        self.active = 0
        self.peak = 0
        self.stop = threading.Event()
        backend = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def setup(self):
                super().setup()
                with backend.lock:
                    backend.connections.add(self.connection)
                    if backend.stop.is_set():
                        self.connection.shutdown(socket.SHUT_RDWR)

            def finish(self):
                try:
                    super().finish()
                finally:
                    with backend.lock:
                        backend.connections.discard(self.connection)

            def log_message(self, *_):
                pass

            def handle(self):
                try:
                    super().handle()
                except ConnectionResetError:
                    pass  # a killed worker closes keep-alive connections abruptly

            def do_POST(self):
                payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                key = payload.get("prompt") or payload.get("messages", [{}])[0].get("content") or payload.get("input")
                with backend.lock:
                    script = backend.scripts.get(key, {})
                    n = sum(c["key"] == key for c in backend.calls)
                    steps = script.get("steps", [{}])
                    step = steps[min(n, len(steps) - 1)]
                    backend.active += 1
                    backend.peak = max(backend.peak, backend.active)
                    backend.calls.append({"key": key, "time": time.monotonic(), "path": self.path,
                                          "body": payload, "headers": dict(self.headers),
                                          "client_cert": bool(self.connection.getpeercert()) if tls else False})
                try:
                    backend.stop.wait(step.get("delay", 0))
                    if step.get("disconnect"):
                        self.close_connection = True
                        self.connection.shutdown(socket.SHUT_RDWR)
                        return
                    status = step.get("status", 200)
                    raw = step.get("raw")
                    body = raw.encode() if raw is not None else json.dumps(step.get("body", SUCCESS)).encode()
                    if status == 204:
                        body = b""
                    self.send_response(status)
                    self.send_header("x-request-id", "upstream-id-must-not-leak")
                    for name, value in step.get("headers", {}).items():
                        self.send_header(name, value)
                    if step.get("gzip"):
                        body = gzip.compress(body)
                        self.send_header("Content-Encoding", "gzip")
                    self.send_header("Content-Length", str(len(body) + (10 if step.get("truncated") else 0)))
                    self.end_headers()
                    self.wfile.write(body)
                    self.wfile.flush()
                    if step.get("truncated"):
                        self.close_connection = True
                        self.connection.shutdown(socket.SHUT_RDWR)
                except (BrokenPipeError, ConnectionResetError, OSError):
                    pass  # client cancellation/timeout is a test stimulus
                finally:
                    with backend.lock:
                        backend.active -= 1

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        # Keep request threads joinable; fixture shutdown releases delayed replies.
        self.server.daemon_threads = False
        if tls:
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            context.load_cert_chain(tls / "cert.pem", tls / "key.pem")
            if client_cert:
                context.load_verify_locations(tls / "ca.pem")
                context.verify_mode = ssl.CERT_REQUIRED
            self.server.socket = context.wrap_socket(self.server.socket, server_side=True)
        self.url = f"{'https' if tls else 'http'}://127.0.0.1:{self.server.server_port}/prefix"
        self.thread = threading.Thread(target=self.server.serve_forever)
        self.thread.start()

    def reset(self, scripts):
        wait_for(lambda: self.active == 0, "backend drained", 10)
        with self.lock:
            self.scripts = scripts
            self.calls = []
            self.peak = 0

    def close(self):
        self.stop.set()
        self.server.shutdown()
        # Close owned keep-alive sockets before joining request threads. Do not
        # depend on a killed client's FIN arriving during fixture teardown.
        with self.lock:
            for connection in self.connections:
                try:
                    connection.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        self.server.server_close()
        self.thread.join()


class Side:
    def __init__(self, name, args, admin, backend, sides):
        self.name, self.args, self.backend = name, args, backend
        self.root = args.output / name
        self.root.mkdir()
        self.db = f"direct_diff_{name}_{uuid.uuid4().hex}"
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(self.db)))
        parsed = urlsplit(args.postgres)
        self.url = urlunsplit(parsed._replace(path="/" + self.db))
        self.processes = {}
        self.logs = []
        self.api_port, self.obs_port, self.worker_port = port(), port(), port()
        self.base = f"http://127.0.0.1:{self.api_port}"
        self.metrics_url = f"http://127.0.0.1:{self.worker_port}"
        self.config = {}
        self.generation = 0
        sides.append(self)
        (self.root / "token").write_text("fixture-secret\n")
        self.configure()
        if name == "rust":
            subprocess.run([args.rust_bin, "--config", str(self.root / "api.yaml"), "migrate"],
                           check=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.start("api")

    def configure(self, *, routing="models", global_limit=20, endpoint_limit=10,
                  minimum=5, aimd=True, retries=2, timeout_ms=1000, token=True,
                  factor=.5, increase=1, distinct=False, initial_ms=20, maximum_ms=100,
                  backend=None, tls=None, client_cert=False, insecure=False, body_limit=67108864):
        url = (backend or self.backend).url
        if self.name == "go":
            database = {"type": "postgresql", "postgresql": {"pool": {"max_connections": 2}}}
            files = {"type": "fs", "fs": {"base_path": str(self.root / "files")}}
            api = {"host": "127.0.0.1", "port": str(self.api_port), "observability_port": str(self.obs_port),
                   "allow_anonymous_tenant": True, "input_headers": {"tenant": "X-MaaS-Username"},
                   "db_client": database, "file_client": files,
                   "api_shutdown_timeout_seconds": 2, "observability_shutdown_timeout_seconds": 2,
                   "file_api": {"max_size_bytes": 1048576, "max_line_count": 100, "default_expiration_seconds": 86400},
                   "batch_api": {"batch_event_ttl_seconds": 3600, "pass_through_headers": ["Authorization", "X-Test-Pass"]}}
            endpoint = {"url": url, "max_retries": retries, "initial_backoff": f"{initial_ms}ms", "max_backoff": f"{maximum_ms}ms",
                        "request_timeout": f"{timeout_ms}ms", "tls_insecure_skip_verify": insecure}
            if token:
                endpoint["api_key_file"] = str(self.root / "token")
            if tls:
                endpoint["tls_ca_cert_file"] = str(tls / "ca.pem")
            if client_cert:
                endpoint.update(tls_client_cert_file=str(tls / "cert.pem"), tls_client_key_file=str(tls / "key.pem"))
            worker = {"dispatch_mode": "sync", "task_wait_time": "50ms", "poll_interval": "100ms", "num_workers": 2,
                      "input_file_max_size_bytes": 1048576, "addr": f"127.0.0.1:{self.worker_port}",
                      "shutdown_timeout": "2s", "work_dir": str(self.root / "work"),
                      "progress_update_interval": "50ms", "default_output_expiration_seconds": 86400,
                      "db_client": database, "file_client": files,
                      "resumable": {"lease_duration": "2s", "recovery_window": "1s"},
                      "concurrency": {"global": global_limit, "per_endpoint": endpoint_limit, "recovery": 1,
                                      "aimd": {"enabled": aimd, "min": minimum, "backoff_factor": factor, "additive_increase": increase}}}
            worker["global_inference_gateway" if routing == "default" else "model_gateways"] = (
                endpoint if routing == "default" else {"difftest-model": endpoint, "alias-model": endpoint})
        else:
            shared = {"compat": "go", "tenancy": {"default_tenant": "default"},
                      "postgres": {"url": self.url, "ssl_mode": "disable", "max_connections": 5},
                      "store": {"filesystem": {"root": str(self.root / "files")}},
                      "sealing": {"enabled": False},
                      "files": {"max_file_bytes": 1048576, "default_expires_after": 86400},
                      "batches": {"pass_through_headers": ["Authorization", "X-Test-Pass"]}}
            api = {**shared, "roles": ["api"], "api": {"listen": f"127.0.0.1:{self.api_port}", "shutdown_delay": 0, "shutdown_timeout": 2},
                   "observability": {"listen": f"127.0.0.1:{self.obs_port}"}}
            endpoint = {"url": url, "max_retries": retries, "initial_backoff_ms": initial_ms, "max_backoff_ms": maximum_ms,
                        "timeout_ms": timeout_ms, "max_response_bytes": body_limit, "insecure_skip_verify": insecure}
            if token:
                endpoint["api_key_file"] = str(self.root / "token")
            if tls:
                endpoint["ca_cert_file"] = str(tls / "ca.pem")
            if client_cert:
                endpoint.update(client_cert_file=str(tls / "cert.pem"), client_key_file=str(tls / "key.pem"))
            worker = {**shared, "roles": ["worker"], "api": {"shutdown_delay": 0, "shutdown_timeout": 2}, "observability": {"listen": f"127.0.0.1:{self.worker_port}"},
                      "worker": {"max_concurrent_batches": 2, "claim_interval_ms": 100, "poll_interval_ms": 50,
                                 "lease_ttl_ms": 2000, "lease_renew_interval_ms": 500,
                                 "batch_notifications": True, "ingest": {"max_lines": 100},
                                 "output": {"default_expires_after_seconds": 86400},
                                 "results": {"spill_threshold_bytes": 16},
                                 "routing": {"default_route": {"destination": "inference"}} if routing == "default" else {
                                     "models": {"difftest-model": {"destination": "inference"}, "alias-model": {"destination": "alias"}}},
                                 "transport": {"kind": "direct", "global_concurrency": global_limit,
                                               "per_endpoint_concurrency": endpoint_limit,
                                               "aimd": {"enabled": aimd, "min": minimum, "backoff_factor": factor, "additive_increase": increase},
                                               "endpoints": {"inference": endpoint, "alias": endpoint}}}}
        if distinct:
            if self.name == "go":
                worker["model_gateways"]["alias-model"] = {**endpoint, "url": url + "/other"}
            else:
                worker["worker"]["transport"]["endpoints"]["alias"] = {**endpoint, "url": url + "/other"}
        self.config = {"api": api, "worker": worker}
        for role, config in self.config.items():
            (self.root / f"{role}.yaml").write_text(yaml.safe_dump(config))

    def start(self, role):
        require(role not in self.processes, f"{self.name} {role} already running")
        self.generation += 1
        log = (self.root / f"{role}-{self.generation}.log").open("w")
        self.logs.append(log)
        command = ([self.args.go_bin, "--role", role] if self.name == "go" else [self.args.rust_bin])
        command += ["--config", str(self.root / f"{role}.yaml")]
        env = {k: v for k, v in os.environ.items() if not k.startswith("BATCH_GATEWAY_")}
        env["DIRECT_DIFF_DATABASE_URL"] = self.url
        process = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
        self.processes[role] = process
        base = self.metrics_url if role == "worker" else f"http://127.0.0.1:{self.obs_port}"

        def ready():
            require(process.poll() is None, f"{self.name} {role} exited; see {log.name}")
            try:
                return http(base, "GET", "/ready")[0] == 200
            except OSError:
                return False
        wait_for(ready, f"{self.name} {role} ready")

    def stop(self, role, kill=False, check=True):
        process = self.processes.pop(role, None)
        if process:
            process.send_signal(signal.SIGKILL if kill else signal.SIGTERM)
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                if check:
                    raise AssertionError(f"{self.name} {role} failed to shut down")
            require(not check or process.returncode == (-signal.SIGKILL if kill else 0),
                    f"{self.name} {role} exit {process.returncode}")

    def call(self, method, path, body=None, headers=None, expected=200, tenant="direct-diff"):
        headers = {"X-MaaS-Username": tenant, **(headers or {})}
        if isinstance(body, dict):
            body = json.dumps(body).encode()
            headers["Content-Type"] = "application/json"
        status, raw = http(self.base, method, path, body, headers)
        require(status == expected, f"{self.name} {method} {path}: HTTP {status}: {raw[:1000]!r}")
        return raw

    def batch(self, lines, endpoint="/v1/chat/completions", window="1h", tenant="direct-diff"):
        boundary = uuid.uuid4().hex
        content = "".join(json.dumps(line) + "\n" for line in lines)
        body = (f"--{boundary}\r\nContent-Disposition: form-data; name=\"purpose\"\r\n\r\nbatch\r\n"
                f"--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"input.jsonl\"\r\n"
                f"Content-Type: application/jsonl\r\n\r\n{content}\r\n--{boundary}--\r\n").encode()
        file = json.loads(self.call("POST", "/v1/files", body,
                                  {"Content-Type": f"multipart/form-data; boundary={boundary}"}, tenant=tenant))
        return json.loads(self.call("POST", "/v1/batches", {"input_file_id": file["id"], "endpoint": endpoint,
                                                            "completion_window": window},
                                   {"Authorization": "Bearer forwarded", "X-Test-Pass": "preserved", "X-Test-Drop": "not-allowed"},
                                   tenant=tenant))["id"]

    def finished(self, batch, tenant="direct-diff"):
        def poll():
            value = json.loads(self.call("GET", "/v1/batches/" + batch, tenant=tenant))
            return value if value["status"] in TERMINAL else None
        info = wait_for(poll, f"{self.name} batch {batch} terminal")
        output = {}
        for kind in ["output", "error"]:
            file = info.get(kind + "_file_id")
            output[kind] = ([json.loads(line) for line in self.call("GET", f"/v1/files/{file}/content", tenant=tenant).splitlines()]
                            if file else [])
        return {"batch": info, "files": output}

    def metrics(self):
        return http(self.metrics_url, "GET", "/metrics")[1].decode()

    def close(self, admin):
        try:
            for role in list(self.processes):
                self.stop(role, check=False)
        finally:
            for log in self.logs:
                log.close()
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(self.db)))


def line(key, endpoint="/v1/chat/completions", model="difftest-model"):
    body = {"model": model, "max_tokens": 4}
    if endpoint == "/v1/chat/completions":
        body["messages"] = [{"role": "user", "content": key}]
    elif endpoint == "/v1/embeddings":
        body["input"] = key
    else:
        body["prompt"] = key
    return {"custom_id": key, "method": "POST", "url": endpoint, "body": body}


def metric(text, name):
    return sum(float(line.rsplit(" ", 1)[1]) for line in text.splitlines()
               if line.startswith(name + "{") or line.startswith(name + " "))


def normalized(result, calls, metrics):
    records = {}
    for kind, lines in result["files"].items():
        require(len({line["custom_id"] for line in lines}) == len(lines), "duplicate output line")
        for item in lines:
            item = copy.deepcopy(item)
            item.pop("id", None)
            response = item.get("response")
            if response:
                matching = [c for c in calls if c["key"] == item["custom_id"]]
                require(matching, "HTTP result has no recorded inference request")
                ids = {next(v for k, v in c["headers"].items() if k.lower() == "x-request-id") for c in matching}
                require(response["request_id"] in ids, "output request_id differs from submitted request ID")
                response["request_id"] = "<request-id>"
            error = item.get("error")
            if error:
                # Both implementations intentionally sanitize differently. Keep the
                # category exact; raw messages remain in report.json for diagnosis.
                if error["code"] in {"PARSE_ERROR", "SERVER_ERROR"}:
                    require(bool(error.get("message")), "empty diagnostic")
                    error["message"] = "<parse/transport diagnostic>"
            records[item["custom_id"]] = {"file": kind, **item}
    return {"status": result["batch"]["status"], "counts": result["batch"]["request_counts"],
            "records": records,
            "calls": [{"path": c["path"], "body": c["body"],
                       "headers": {k.lower(): v for k, v in c["headers"].items()
                                   if k.lower() in {"authorization", "x-test-pass", "x-test-drop", "content-type"}},
                       "client_cert": c["client_cert"]} for c in calls],
            "tokens": {key: metric(metrics, key) for key in ["batch_request_prompt_tokens_total", "batch_request_generation_tokens_total"]},
            "capacity_signals": {signal: sum(float(row.rsplit(" ", 1)[1]) for row in metrics.splitlines()
                                             if row.startswith("batch_processor_aimd_decreases_total{") and f'signal="{signal}"' in row)
                                 for signal in ["429", "5xx", "capacity_retry"]},
            "aimd": {key: metric(metrics, key) for key in ["batch_processor_aimd_concurrency_limit",
                       "batch_processor_aimd_decreases_total", "batch_processor_aimd_increases_total"]}}


def cases():
    result = []
    for status in [200, 201, 204, 400, 401, 403, 404, 408, 409, 422, 429, 500, 501, 502, 503, 504, 599]:
        result.append({"name": f"status-{status}", "steps": [{"status": status}]})
    for status in [200, 400, 503]:
        for name, raw in [("empty", ""), ("null", "null"), ("array", "[]"), ("scalar", "true"), ("malformed", "not-json")]:
            result.append({"name": f"body-{status}-{name}", "steps": [{"status": status, "raw": raw}]})
    for status in [429, 500, 502, 503, 504]:
        result.append({"name": f"retry-{status}-success", "steps": [{"status": status}, {}]})
    result += [{"name": "retry-capacity-then-client-error", "steps": [{"status": 429}, {"status": 400}]},
               {"name": "network-retry", "steps": [{"disconnect": True}, {}]},
               {"name": "network-exhausted", "steps": [{"disconnect": True}]},
               {"name": "body-read-retry", "steps": [{"status": 503, "truncated": True}, {}]},
               {"name": "timeout-retry", "steps": [{"delay": .15}, {}], "settings": {"timeout_ms": 50}},
               {"name": "timeout-exhausted", "steps": [{"delay": .15}], "settings": {"timeout_ms": 50}},
               {"name": "gzip", "steps": [{"gzip": True}]},
               {"name": "no-retries", "steps": [{"status": 503}, {}], "settings": {"retries": 0}},
               {"name": "forwarded-auth", "steps": [{}], "settings": {"token": False}},
               {"name": "default-model-route", "steps": [{}], "model": "not-in-model-map", "settings": {"routing": "default"}},
               {"name": "unknown-model", "steps": [{}], "model": "not-in-model-map"}]
    result += [
        {"name": "redirect-not-followed", "steps": [{"status": 307, "headers": {"Location": "/prefix/redirected"}}, {}]},
        {"name": "response-byte-limit", "steps": [{}], "settings": {"body_limit": 32}},
    ]
    for status in [429, 503, 500]:
        result.append({"name": f"ttl-{status}", "steps": [{"status": status, "headers": {"x-llm-d-request-dropped-reason": "rejected-ttl-expired"}}]})
    for status in [429, 503]:
        for name, value in [("zero", "0"), ("clamped", "1"), ("invalid", "bad"), ("past", "Thu, 01 Jan 1970 00:00:00 GMT"),
                            ("future", "Thu, 01 Jan 2099 00:00:00 GMT")]:
            result.append({"name": f"retry-after-{status}-{name}", "steps": [{"status": status, "headers": {"Retry-After": value}}, {}]})
    for endpoint in ["/v1/completions", "/v1/embeddings"]:
        result.append({"name": endpoint.rsplit("/", 1)[1], "endpoint": endpoint, "steps": [{}]})
    result += [
        {"name": "global-limit", "kind": "concurrency", "settings": {"global_limit": 2, "endpoint_limit": 2, "distinct": True}, "mix_models": True, "batches": 1, "peak": 2},
        {"name": "endpoint-shared-across-models-and-batches", "kind": "concurrency", "settings": {"endpoint_limit": 1}, "batches": 2, "peak": 1},
        {"name": "global-limit-per-batch", "kind": "concurrency", "settings": {"global_limit": 1, "endpoint_limit": 1, "distinct": True}, "batches": 2, "peak": 2},
        {"name": "distinct-model-destinations", "kind": "concurrency", "settings": {"distinct": True}, "batches": 2, "peak": None},
        {"name": "aimd-windows", "kind": "aimd", "settings": {}},
        {"name": "aimd-floor-and-additive-step", "kind": "aimd", "settings": {"endpoint_limit": 7, "minimum": 2, "increase": 2}},
    ]
    result += [{"name": name, "kind": "lifecycle"} for name in ["cancel-inflight", "deadline-inflight", "cancel-backoff", "deadline-backoff", "kill-before-result", "kill-after-checkpoint", "graceful-restart"]]
    result += [{"name": name, "kind": "tls"} for name in ["trusted-tls", "mutual-tls", "untrusted-tls", "insecure-tls"]]
    result += [{"name": name, "kind": "validation", "settings": settings} for name, settings in [
        ("reject-zero-global", {"global_limit": 0}),
        ("reject-zero-endpoint", {"endpoint_limit": 0}),
        ("reject-endpoint-above-global", {"global_limit": 5}),
        ("reject-zero-aimd-floor", {"minimum": 0}),
        ("reject-aimd-floor-above-limit", {"minimum": 11}),
        ("reject-zero-backoff-factor", {"factor": 0}),
        ("reject-unit-backoff-factor", {"factor": 1}),
        ("reject-zero-increase", {"increase": 0}),
        ("reject-negative-retries", {"retries": -1}),
    ]]
    return result



def validate_usage(result):
    if (result["files"]["output"] and not result["files"]["error"]
            and all(200 <= item["response"]["status_code"] < 300 for item in result["files"]["output"])):
        bodies = [(item.get("response") or {}).get("body") for item in result["files"]["output"]]
        if all(isinstance(body, dict) and isinstance(body.get("usage"), dict) for body in bodies):
            require(result["batch"]["usage"]["total_tokens"] == sum(body["usage"]["total_tokens"] for body in bodies),
                    "durable batch usage does not match completed output")

def run_case(side, backend, case):
    side.stop("worker")
    backend.reset({case["name"]: case})
    side.configure(**case.get("settings", {}))
    side.start("worker")
    endpoint = case.get("endpoint", "/v1/chat/completions")
    request = line(case["name"], endpoint, case.get("model", "difftest-model"))
    batch = side.batch([request], endpoint)
    result = side.finished(batch)
    if side.name == "rust":
        validate_usage(result)
    with backend.lock:
        calls = copy.deepcopy(backend.calls)
    metrics = side.metrics()
    normalized_result = normalized(result, calls, metrics)
    # Retry timestamps vary with jitter and scheduling. Check the actual delays
    # against Go's interval bounds instead of masking timing without assertions.
    attempts = case.get("settings", {}).get("retries", 2)
    initial, maximum = .020, .100
    for index, (before, after) in enumerate(zip(calls, calls[1:]), start=1):
        step = case["steps"][min(index - 1, len(case["steps"]) - 1)]
        status = step.get("status", 200)
        if status == 307:
            continue  # a redirect is not a timed retry
        header = step.get("headers", {}).get("Retry-After")
        base = initial * (3 if status == 429 else 1)
        cap = maximum / 2 if status in [502, 503, 504] else maximum
        interval = base if index == 1 else min(base * 2 ** (index - 1), cap)
        lower, upper = max(initial, .5 * interval), min(maximum, 1.5 * interval)
        if status in [429, 503] and header in ["0", "Thu, 01 Jan 1970 00:00:00 GMT"]:
            lower = upper = initial
        if status in [429, 503] and header in ["1", "Thu, 01 Jan 2099 00:00:00 GMT"]:
            lower = upper = maximum
        elapsed = after["time"] - before["time"]
        response_wait = min(step.get("delay", 0), case.get("settings", {}).get("timeout_ms", 1000) / 1000)
        require(elapsed >= lower + response_wait - .008, f"retry {index} was too early: {elapsed}")
        require(elapsed <= upper + response_wait + .5, f"retry {index} exceeded backoff envelope: {elapsed}")
    require(len(calls) <= attempts + 1, "HTTP retry budget exceeded")
    for call in normalized_result["calls"]:
        require(call["body"] == request["body"], "request body was changed")
        require(call["path"] == "/prefix" + endpoint or
                (case["name"] == "redirect-not-followed" and side.name == "go" and call["path"] == "/prefix/redirected"),
                "wrong destination path")
        require(call["headers"].get("authorization") == ("Bearer fixture-secret" if case.get("settings", {}).get("token", True) else "Bearer forwarded"), "wrong authorization precedence")
        require(call["headers"].get("x-test-pass") == "preserved", "allowlisted header lost")
        require("x-test-drop" not in call["headers"], "unallowlisted header forwarded")
    return {"raw": result, "calls": calls, "metrics": metrics, "normalized": normalized_result}



def finish_observation(side, backend, batch):
    result = side.finished(batch)
    if side.name == "rust":
        validate_usage(result)
    with backend.lock:
        calls = copy.deepcopy(backend.calls)
    metrics = side.metrics()
    return {"raw": result, "calls": calls, "metrics": metrics,
            "normalized": normalized(result, calls, metrics)}


def run_concurrency(side, backend, case):
    side.stop("worker")
    scripts = {}
    batches = []
    side.configure(aimd=False, **case["settings"])
    for batch_number in range(case["batches"]):
        requests = [line(f"parallel-{batch_number}-{n}", model="alias-model" if batch_number or (case.get("mix_models") and n % 2) else "difftest-model") for n in range(8)]
        scripts.update({request["custom_id"]: {"steps": [{"delay": .15}]} for request in requests})
        batches.append(side.batch(requests))
    backend.reset(scripts)
    side.start("worker")
    observations = [finish_observation(side, backend, batch) for batch in batches]
    require(len(backend.calls) == 8 * case["batches"], "concurrency run lost/repeated inference")
    if case["peak"] is not None:
        require(backend.peak == case["peak"], f"expected peak {case['peak']}, got {backend.peak}")
    for call in backend.calls:
        expected = "/prefix/v1/chat/completions"
        if case["settings"].get("distinct") and call["body"]["model"] == "alias-model":
            expected = "/prefix/other/v1/chat/completions"
        require(call["path"] == expected, "model routed to wrong destination")
    # Completion and HTTP request order are scheduler-dependent; compare each
    # input's output and route, and assert peak occupancy separately above.
    records = {key: value for observation in observations for key, value in observation["normalized"]["records"].items()}
    calls = sorted(({"key": call["key"], "body": call["body"], "path": call["path"]} for call in backend.calls), key=lambda c: c["key"])
    return {"raw": observations, "peak": backend.peak,
            "normalized": {"records": records, "calls": calls,
                           "counts": [observation["normalized"]["counts"] for observation in observations]}}


def run_aimd(side, backend, case):
    side.stop("worker")
    side.configure(retries=0, **case["settings"])
    backend.reset({"overload": {"steps": [{"status": 429}]}})
    side.start("worker")
    limits, observations = [], []
    maximum = case["settings"].get("endpoint_limit", 10)
    minimum = case["settings"].get("minimum", 5)
    increase = case["settings"].get("increase", 1)
    expected_limit = maximum
    successes = 0
    for n in range(25):
        key = "overload" if n in [0, 23, 24] else f"success-{n}"
        batch = side.batch([line(key)])
        observation = finish_observation(side, backend, batch)
        if key == "overload":
            expected_limit = max(minimum, int(expected_limit * .5))
            successes = 0
        else:
            successes += 1
            if successes >= expected_limit:
                expected_limit = min(maximum, expected_limit + increase)
                successes = 0
        limit = observation["normalized"]["aimd"]["batch_processor_aimd_concurrency_limit"]
        require(limit == expected_limit, f"AIMD step {n}: got {limit}, want {expected_limit}")
        limits.append(limit)
        observations.append(observation)
    return {"raw": observations, "normalized": {"limits": limits, "signals": observations[-1]["normalized"]["capacity_signals"]}}


def run_lifecycle(side, backend, case):
    side.stop("worker")
    name = case["name"]
    backoff = name.endswith("backoff")
    side.configure(global_limit=1, endpoint_limit=1, aimd=False, retries=2 if backoff else 0,
                   timeout_ms=10000, initial_ms=5000 if backoff else 20, maximum_ms=5000 if backoff else 100)
    scripts = {"slow": {"steps": [{"delay": 4}, {}]}, "fast": {"steps": [{}]}}
    if backoff:
        scripts["slow"] = {"steps": [{"status": 503}, {}]}
    backend.reset(scripts)
    side.start("worker")
    requests = [line("fast"), line("slow")] if name == "kill-after-checkpoint" else [line("slow")]
    if name in ["cancel-inflight", "deadline-inflight"]:
        requests.append(line("waiting-for-permit"))
    batch = side.batch(requests, window="2s" if name.startswith("deadline") else "1h")
    wait_for(lambda: any(c["key"] == "slow" for c in backend.calls), "inference started")
    if name.startswith("cancel"):
        side.call("POST", f"/v1/batches/{batch}/cancel")
    elif name in ["kill-before-result", "kill-after-checkpoint", "graceful-restart"]:
        if name == "kill-after-checkpoint":
            def committed():
                value = json.loads(side.call("GET", f"/v1/batches/{batch}"))
                return value["request_counts"]["completed"] == 1
            wait_for(committed, "first line checkpointed")
        side.stop("worker", kill=name != "graceful-restart")
        side.start("worker")
    observation = finish_observation(side, backend, batch)
    expected = "cancelled" if name.startswith("cancel") else "expired" if name.startswith("deadline") else "completed"
    require(observation["normalized"]["status"] == expected, f"{name}: unexpected terminal state")
    if name.startswith(("cancel", "deadline")):
        require(len(backend.calls) == 1, "cancel/deadline allowed a waiting request or retry to execute")
    if name == "kill-after-checkpoint":
        require(sum(c["key"] == "fast" for c in backend.calls) == 1, "committed line was executed again")
    # Inference already accepted by the backend may continue after cancellation;
    # compare terminal output/checkpoint semantics, not the old socket's lifetime.
    value = observation["normalized"]
    observation["normalized"] = {key: value[key] for key in ["status", "counts", "records"]}
    return observation



def run_validation(side, backend, case):
    side.stop("worker")
    backend.reset({})
    side.configure(**case["settings"])
    command = ([side.args.go_bin, "--role", "worker"] if side.name == "go" else [side.args.rust_bin, "--check"])
    command += ["--config", str(side.root / "worker.yaml")]
    env = {k: v for k, v in os.environ.items() if not k.startswith("BATCH_GATEWAY_")}
    env["DIRECT_DIFF_DATABASE_URL"] = side.url
    process = subprocess.run(command, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=10)
    require(process.returncode != 0, "invalid direct configuration was accepted")
    require(not backend.calls, "invalid configuration reached inference")
    return {"exit": process.returncode, "diagnostic": process.stdout.decode(), "normalized": {"rejected": True}}

def run_tls(side, case, args):
    tls = args.output / "tls"
    name = case["name"]
    backend = Backend(tls, client_cert=name == "mutual-tls")
    try:
        settings = {"backend": backend, "retries": 0}
        if name in ["trusted-tls", "mutual-tls"]:
            settings["tls"] = tls
        if name == "mutual-tls":
            settings["client_cert"] = True
        if name == "insecure-tls":
            settings["insecure"] = True
        observation = run_case(side, backend, {"name": name, "steps": [{}], "settings": settings})
        require(bool(observation["calls"]) == (name != "untrusted-tls"), "TLS authentication outcome differs")
        return observation
    finally:
        side.stop("worker")
        backend.close()


def differences(left, right, path=""):
    if isinstance(left, dict) and isinstance(right, dict):
        return [difference for key in sorted(left.keys() | right.keys())
                for difference in differences(left.get(key), right.get(key), path + "/" + key.replace("~", "~0").replace("/", "~1"))]
    if left == right:
        return []
    return [{"path": path, "left": left, "right": right}]


def compare(entry, allowlist):
    actual = differences(entry["go"]["normalized"], entry["rust"]["normalized"])
    expected = [item for item in allowlist if item["case"] == entry["name"]]
    entry["differences"] = actual
    entry["allowed"] = expected
    for diff in actual:
        require(any(all(item[key] == diff[key] for key in ["path", "left", "right"]) for item in expected),
                f"unexpected difference at {diff['path']}: {diff['left']!r} != {diff['right']!r}")
    for item in expected:
        require(any(all(item[key] == diff[key] for key in ["path", "left", "right"]) for diff in actual),
                f"stale allowlist at {item['path']}")


def verify_oracle(sides, backend):
    case = {"name": "oracle-body-mutation", "steps": [{}]}
    entry = {"name": case["name"]}
    entry["go"] = run_case(sides[0], backend, case)
    altered = copy.deepcopy(SUCCESS)
    altered["choices"][0]["message"]["content"] = "deliberately different backend response"
    entry["rust"] = run_case(sides[1], backend, {**case, "steps": [{"body": altered}]})
    found = differences(entry["go"]["normalized"], entry["rust"]["normalized"])
    require(len(found) == 1 and found[0]["path"] == "/records/oracle-body-mutation/response/body/choices",
            f"negative control did not isolate response drift: {found}")
    try:
        compare(entry, [])
    except AssertionError:
        entry["detected"] = True
    else:
        raise AssertionError("differential oracle accepted deliberately different responses")
    print("PASS negative control: deliberate backend response drift rejected", flush=True)
    return entry

def main():
    if sys.argv[1:] == ["--self-test"]:
        suite = unittest.defaultTestLoader.discover(str(Path(__file__).parent), pattern="test_harness.py")
        return not unittest.TextTestRunner(verbosity=2).run(suite).wasSuccessful()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--postgres", default=os.environ.get("TEST_POSTGRES_URL"), required=not os.environ.get("TEST_POSTGRES_URL"))
    parser.add_argument("--go-bin", type=Path, required=True)
    parser.add_argument("--rust-bin", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--case", action="append", default=[])
    args = parser.parse_args()
    args.output = args.output.resolve()
    args.output.mkdir(parents=True, exist_ok=False)
    args.go_bin, args.rust_bin = args.go_bin.resolve(), args.rust_bin.resolve()
    selected = [case for case in cases() if not args.case or case["name"] in args.case]
    require(selected and set(args.case) <= {case["name"] for case in selected}, "unknown/empty case selection")
    tls = args.output / "tls"
    tls.mkdir()
    certificate_commands = [
        ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-sha256",
         "-subj", "/CN=direct-difftest-ca", "-addext", "basicConstraints=critical,CA:TRUE",
         "-keyout", str(tls / "ca-key.pem"), "-out", str(tls / "ca.pem")],
        ["req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost",
         "-keyout", str(tls / "key.pem"), "-out", str(tls / "request.pem")],
        ["x509", "-req", "-in", str(tls / "request.pem"), "-CA", str(tls / "ca.pem"),
         "-CAkey", str(tls / "ca-key.pem"), "-CAcreateserial", "-days", "1", "-sha256",
         "-extfile", str(tls / "extensions"), "-out", str(tls / "cert.pem")],
    ]
    (tls / "extensions").write_text("subjectAltName=IP:127.0.0.1,DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth,clientAuth\n")
    for command in certificate_commands:
        subprocess.run(["openssl", *command], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    allowlist = json.loads(Path(__file__).with_name("allowlist.json").read_text())
    report = {"cases": [], "failures": []}
    backend = Backend()
    sides = []
    with psycopg.connect(args.postgres, autocommit=True) as admin:
        try:
            for name in ["go", "rust"]:
                Side(name, args, admin, backend, sides)
            for case in selected:
                entry = {"name": case["name"]}
                try:
                    for side in sides:
                        kind = case.get("kind")
                        if kind == "tls":
                            entry[side.name] = run_tls(side, case, args)
                        else:
                            runner = {"concurrency": run_concurrency, "aimd": run_aimd, "lifecycle": run_lifecycle, "validation": run_validation}.get(kind, run_case)
                            entry[side.name] = runner(side, backend, case)
                    compare(entry, allowlist)
                    print("PASS", case["name"], flush=True)
                except Exception as error:
                    entry["error"] = str(error)
                    report["failures"].append(case["name"])
                    print("FAIL", case["name"], str(error), flush=True)
                report["cases"].append(entry)
                (args.output / "report.json").write_text(json.dumps(report, indent=2))
                if "error" in entry:
                    break  # unfinished work from a failed case must not contaminate another
            if not report["failures"] and not args.case:
                report["negative_control"] = verify_oracle(sides, backend)
                (args.output / "report.json").write_text(json.dumps(report, indent=2))
        finally:
            # ExitStack still runs every cleanup if one database drop fails.
            with ExitStack() as cleanup:
                cleanup.callback(backend.close)
                for side in sides:
                    cleanup.callback(side.close, admin)
    print(f"{len(report['cases'])} cases, {len(report['failures'])} failures; {args.output / 'report.json'}")
    return bool(report["failures"])


if __name__ == "__main__":
    raise SystemExit(main())
