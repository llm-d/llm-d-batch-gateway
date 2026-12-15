# /// script
# requires-python = ">=3.12"
# dependencies = ["PyYAML==6.0.3", "openai==3.66.0", "httpx==0.28.1"]
# ///
"""Exercise real progress alerts in an owned qualification namespace, without paging."""

import argparse
import base64
import json
import subprocess
import tempfile
import time
import uuid
from pathlib import Path

import httpx
import openai
import yaml

HERE = Path(__file__).resolve().parent
CHART = HERE.parent / "chart/batch-gateway"
NAME = "progress-qualification"
IMAGE = "docker.io/prom/prometheus@sha256:1f0f50f06acaceb0f5670d2c8a658a599affe7b0d8e78b898c1035653849a702"


def run(*cmd, data=None):
    result = subprocess.run(cmd, input=data, text=True, capture_output=True, check=True)
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    kc = ["kubectl", "--context", args.context, "-n", args.namespace]

    def k(*cmd, data=None):
        return run(*kc, *cmd, data=data)

    ns = json.loads(k("get", "namespace", args.namespace, "-o", "json"))
    if (
        ns["metadata"].get("labels", {}).get("batch-gateway.llm-d.ai/qualification")
        != "true"
    ):
        raise RuntimeError("refusing faults outside an owned qualification namespace")
    if k("get", "deployment", NAME, "--ignore-not-found", "-o", "name").strip():
        raise RuntimeError(
            "qualification monitor already exists; inspect it before retrying"
        )
    originals = {
        name: json.loads(k("get", "deployment", name, "-o", "json"))["spec"]["replicas"]
        for name in ["batch-gateway-worker", "batch-gateway-gc", "seaweedfs"]
    }
    if not all(originals.values()):
        raise RuntimeError("all fault targets must start with replicas")
    report = {
        "context": "qualification-cluster",  # Keep local kubeconfig names out of published evidence.
        "namespace": args.namespace,
        "started_at": time.time(),
        "source_commit": run("git", "-C", str(HERE), "rev-parse", "HEAD").strip(),
        "source_dirty": bool(
            run("git", "-C", str(HERE), "status", "--porcelain").strip()
        ),
        "prometheus_image": IMAGE,
        "notifications": "No Alertmanager configured; no PrometheusRule persisted",
        "scenarios": [],
        "alert_transitions": [],
    }
    report["gateway_images"] = json.loads(
        k("get", "deployment/batch-gateway-gc", "-o", "json")
    )["spec"]["template"]["spec"]["containers"][0]["image"]
    # Shorten only the isolated evaluator's thresholds, not deployed gateway config.
    overrides = {
        "enabled": True,
        "interval": "5s",
        "progressUnavailable": {"seconds": 60, "for": "15s"},
        "unownedBatches": {"seconds": 15, "for": "15s"},
        "progressStalled": {"seconds": 15, "for": "15s"},
        "deadlineExceeded": {"for": "15s"},
        "fileCleanupLag": {"seconds": 15, "for": "15s"},
        "gcSweepStalled": {"seconds": 75, "for": "15s"},
    }
    report["qualification_rules"] = overrides
    rendered = run(
        "helm",
        "template",
        "batch-gateway",
        str(CHART),
        "--namespace",
        args.namespace,
        "-f",
        "-",
        "--show-only",
        "templates/prometheusrule.yaml",
        data=yaml.safe_dump({"prometheusRule": overrides}),
    )
    rules = yaml.safe_load(rendered)["spec"]
    config = {
        "global": {"scrape_interval": "5s", "evaluation_interval": "5s"},
        "rule_files": ["/etc/prometheus/rules.yaml"],
        "scrape_configs": [
            {
                "job_name": NAME,
                "kubernetes_sd_configs": [
                    {"role": "pod", "namespaces": {"names": [args.namespace]}}
                ],
                "relabel_configs": [
                    {
                        "source_labels": [
                            "__meta_kubernetes_pod_label_app_kubernetes_io_instance",
                            "__meta_kubernetes_pod_label_app_kubernetes_io_component",
                            "__meta_kubernetes_pod_container_port_name",
                        ],
                        "regex": "batch-gateway;gc;observability",
                        "action": "keep",
                    },
                    {
                        "source_labels": ["__meta_kubernetes_namespace"],
                        "target_label": "namespace",
                    },
                    {
                        "source_labels": ["__meta_kubernetes_pod_name"],
                        "target_label": "pod",
                    },
                    {
                        "target_label": "service",
                        "replacement": "batch-gateway-observability",
                    },
                ],
            }
        ],
    }
    metadata = {"name": NAME, "namespace": args.namespace, "labels": {"app": NAME}}
    docs = [
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": metadata},
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "Role",
            "metadata": metadata,
            "rules": [
                {
                    "apiGroups": [""],
                    "resources": ["pods"],
                    "verbs": ["get", "list", "watch"],
                }
            ],
        },
        {
            "apiVersion": "rbac.authorization.k8s.io/v1",
            "kind": "RoleBinding",
            "metadata": metadata,
            "roleRef": {
                "apiGroup": "rbac.authorization.k8s.io",
                "kind": "Role",
                "name": NAME,
            },
            "subjects": [
                {"kind": "ServiceAccount", "name": NAME, "namespace": args.namespace}
            ],
        },
        {
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": metadata,
            "data": {
                "prometheus.yml": yaml.safe_dump(config),
                "rules.yaml": yaml.safe_dump(rules),
            },
        },
        {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": metadata,
            "spec": {
                "replicas": 1,
                "selector": {"matchLabels": {"app": NAME}},
                "template": {
                    "metadata": {"labels": {"app": NAME}},
                    "spec": {
                        "serviceAccountName": NAME,
                        "securityContext": {
                            "runAsNonRoot": True,
                            "runAsUser": 65534,
                            "fsGroup": 65534,
                        },
                        "containers": [
                            {
                                "name": "prometheus",
                                "image": IMAGE,
                                "args": [
                                    "--config.file=/etc/prometheus/prometheus.yml",
                                    "--storage.tsdb.path=/prometheus",
                                    "--storage.tsdb.retention.time=2h",
                                ],
                                "ports": [{"containerPort": 9090}],
                                "resources": {
                                    "requests": {"cpu": "100m", "memory": "128Mi"},
                                    "limits": {"memory": "512Mi"},
                                },
                                "securityContext": {
                                    "allowPrivilegeEscalation": False,
                                    "capabilities": {"drop": ["ALL"]},
                                },
                                "volumeMounts": [
                                    {"name": "config", "mountPath": "/etc/prometheus"},
                                    {"name": "data", "mountPath": "/prometheus"},
                                ],
                            }
                        ],
                        "volumes": [
                            {"name": "config", "configMap": {"name": NAME}},
                            {"name": "data", "emptyDir": {}},
                        ],
                    },
                },
            },
        },
    ]
    manifest = yaml.safe_dump_all(docs)
    forwards = []
    lock = None
    files = []
    client = None
    last_alerts = None

    def scale(name, replicas):
        k("scale", "deployment/" + name, f"--replicas={replicas}")
        k("rollout", "status", "deployment/" + name, "--timeout=5m")
        if replicas == 0:
            selector = json.loads(k("get", "deployment/" + name, "-o", "json"))["spec"][
                "selector"
            ]["matchLabels"]
            k(
                "wait",
                "--for=delete",
                "pod",
                "-l",
                ",".join(f"{key}={value}" for key, value in selector.items()),
                "--timeout=3m",
            )

    def wait_for(description, predicate, timeout=240):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(3)
        raise TimeoutError(description)

    def query(expression):
        response = httpx.get(
            "http://127.0.0.1:19091/api/v1/query",
            params={"query": expression},
            timeout=10,
        )
        response.raise_for_status()
        return response.json()["data"]["result"]

    def alerts():
        nonlocal last_alerts
        response = httpx.get("http://127.0.0.1:19091/api/v1/alerts", timeout=10)
        response.raise_for_status()
        active = response.json()["data"]["alerts"]
        summary = sorted(
            (
                a["labels"]["alertname"],
                a["state"],
                a["labels"].get(
                    "status", a["labels"].get("reason", a["labels"].get("sweep", ""))
                ),
            )
            for a in active
        )
        if summary != last_alerts:
            report["alert_transitions"].append({"time": time.time(), "alerts": summary})
            print(json.dumps(report["alert_transitions"][-1]), flush=True)
            last_alerts = summary
        return {a["labels"]["alertname"] for a in active if a["state"] == "firing"}

    def expect(names, present=True, timeout=240):
        expected = {"BatchGateway" + name for name in names}
        wait_for(
            f"alerts {expected} present={present}",
            lambda: expected <= alerts() if present else not expected & alerts(),
            timeout,
        )

    def scenario(name, started):
        report["scenarios"].append(
            {"name": name, "passed": True, "seconds": round(time.time() - started, 1)}
        )
        print(name + " passed", flush=True)

    def upload():
        lines = [
            {
                "custom_id": f"line-{i}",
                "method": "POST",
                "url": "/v1/chat/completions",
                "body": {
                    "model": "difftest-model",
                    "messages": [{"role": "user", "content": "Say hello."}],
                    "max_tokens": 16,
                },
            }
            for i in range(64)
        ]
        file = client.files.create(
            file=(
                "progress.jsonl",
                ("\n".join(map(json.dumps, lines)) + "\n").encode(),
            ),
            purpose="batch",
        )
        files.append(file.id)
        return file.id

    try:
        k("apply", "-f", "-", data=manifest)
        k("rollout", "status", "deployment/" + NAME, "--timeout=3m")
        for target, ports in [
            ("deployment/" + NAME, "19091:9090"),
            ("service/batch-gateway-api", "18101:8000"),
        ]:
            forwards.append(
                subprocess.Popen(
                    [*kc, "port-forward", target, ports],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                )
            )
        time.sleep(3)
        if any(p.poll() is not None for p in forwards):
            raise RuntimeError("port-forward failed")
        token = base64.b64decode(
            json.loads(k("get", "secret", "e2e-proxy-token", "-o", "json"))["data"][
                "token"
            ]
        ).decode()
        client = openai.OpenAI(
            base_url="http://127.0.0.1:18101/v1",
            api_key="qualification",
            default_headers={
                "x-tenant-id": "progress-" + uuid.uuid4().hex,
                "X-Gateway-Token": token,
            },
        )
        wait_for(
            "fresh snapshot",
            lambda: bool(
                query(
                    "time() - batch_gateway_progress_last_success_timestamp_seconds < 60"
                )
            ),
        )
        expect(
            [
                "ProgressUnavailable",
                "UnownedBatches",
                "ProgressStalled",
                "DeadlineExceeded",
                "FileCleanupLag",
                "GCSweepStalled",
            ],
            False,
        )
        started = time.time()
        scale("batch-gateway-worker", 0)
        input_id = upload()
        batch = client.batches.create(
            input_file_id=input_id,
            endpoint="/v1/chat/completions",
            completion_window="24h",
        )
        expired = client.batches.create(
            input_file_id=input_id,
            endpoint="/v1/chat/completions",
            completion_window="10s",
        )
        report["batches"] = [batch.id, expired.id]
        expect(["UnownedBatches", "ProgressStalled", "DeadlineExceeded"])
        scale("batch-gateway-worker", originals["batch-gateway-worker"])
        wait_for(
            "batch completion",
            lambda: client.batches.retrieve(batch.id).status == "completed",
            600,
        )
        wait_for(
            "batch expiry",
            lambda: client.batches.retrieve(expired.id).status == "expired",
            120,
        )
        completed = client.batches.retrieve(batch.id)
        rows = [
            json.loads(line)
            for line in client.files.content(completed.output_file_id)
            .read()
            .splitlines()
        ]
        assert [row["custom_id"] for row in rows] == [f"line-{i}" for i in range(64)]
        assert all(
            row["response"]["status_code"] == 200 and row.get("error") is None
            for row in rows
        )
        assert (
            completed.request_counts.completed == 64
            and completed.request_counts.failed == 0
        )
        files.extend(
            x for x in [completed.output_file_id, completed.error_file_id] if x
        )
        expect(["UnownedBatches", "ProgressStalled", "DeadlineExceeded"], False)
        report["output_lines"] = len(rows)
        scenario(
            "worker outage, stalled progress, deadline and ordered recovery", started
        )

        started = time.time()
        cleanup_id = upload()
        scale("seaweedfs", 0)
        client.files.delete(cleanup_id)
        expect(["FileCleanupLag"])
        assert query(
            "time() - batch_gateway_progress_last_success_timestamp_seconds < 60"
        ), "cleanup failure must not stop snapshots"
        scale("seaweedfs", originals["seaweedfs"])
        expect(["FileCleanupLag"], False, 600)
        scenario("object-store outage and durable cleanup recovery", started)

        expect(["GCSweepStalled"], False)
        started = time.time()
        # SHARE blocks sweep writes but permits the collector's ACCESS SHARE reads.
        # The server also bounds this test lock if the harness loses connectivity.
        with tempfile.TemporaryFile(mode="w+") as output:
            lock = subprocess.Popen(
                [
                    *kc,
                    "exec",
                    "-i",
                    "deployment/postgres",
                    "--",
                    "psql",
                    "-U",
                    "postgres",
                    "-d",
                    "batch_gateway",
                    "-v",
                    "ON_ERROR_STOP=1",
                    "-qAt",
                ],
                stdin=subprocess.PIPE,
                stdout=output,
                stderr=output,
                text=True,
            )
            lock.stdin.write(
                "BEGIN; SET LOCAL idle_in_transaction_session_timeout = '180s'; LOCK TABLE batch_gateway_files IN SHARE MODE; SELECT 'LOCKED';\n"
            )
            lock.stdin.flush()

            def locked():
                output.seek(0)
                return "LOCKED" in output.read()

            wait_for("GC table lock", locked, 30)
            expect(["GCSweepStalled"], timeout=150)
            assert query(
                "time() - batch_gateway_progress_last_success_timestamp_seconds < 60"
            ), "blocked sweep must not stop snapshots"
            lock.communicate("COMMIT;\n", timeout=15)
            assert lock.returncode == 0
            lock = None
        expect(["GCSweepStalled"], False)
        scenario("blocked GC sweep with independently fresh snapshots", started)

        started = time.time()
        scale("batch-gateway-gc", 0)
        expect(["ProgressUnavailable"], timeout=150)
        scale("batch-gateway-gc", originals["batch-gateway-gc"])
        expect(["ProgressUnavailable"], False)
        scenario("missing collector and restart recovery", started)
        report["final_metrics"] = query(
            '{__name__=~"batch_gateway_(active_batches|cleanup_pending_files|progress_.*|gc_last_success_timestamp_seconds)"}'
        )
        report["passed"] = True
    finally:
        if lock is not None:
            try:
                lock.communicate("ROLLBACK;\n", timeout=15)
            except (subprocess.TimeoutExpired, BrokenPipeError):
                lock.kill()
                lock.wait()
        for name, replicas in originals.items():
            try:
                scale(name, replicas)
            except (subprocess.CalledProcessError, OSError) as error:
                report.setdefault("cleanup_errors", []).append(
                    type(error).__name__ + ": " + name
                )
        if client is not None:
            for file_id in files:
                try:
                    client.files.delete(file_id)
                except openai.APIError:
                    pass
            client.close()
        for forward in forwards:
            forward.terminate()
            forward.wait(timeout=10)
        try:
            k("delete", "-f", "-", "--ignore-not-found", data=manifest)
        finally:
            if report.get("cleanup_errors"):
                report["passed"] = False
            report["finished_at"] = time.time()
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps(report, indent=2) + "\n")

    if report.get("cleanup_errors"):
        raise RuntimeError(
            "qualification cleanup failed; inspect the report and restore replicas"
        )


if __name__ == "__main__":
    main()
