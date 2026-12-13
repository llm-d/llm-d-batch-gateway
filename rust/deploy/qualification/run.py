# /// script
# requires-python = ">=3.12"
# dependencies = ["PyYAML==6.0.3", "openai==3.66.0"]
# ///
"""Durable, isolated real-cluster qualification. Run with uv run run.py --help."""

import argparse
import base64
import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

import openai
import yaml

HERE = Path(__file__).resolve().parent
E2E = HERE.parent / "e2e"
LABEL = "batch-gateway.llm-d.ai/qualification"
TERMINAL = {"completed", "failed", "expired", "cancelled"}


def run(*cmd, data=None):
    result = subprocess.run(cmd, input=data, text=True, capture_output=True)
    if result.returncode:
        print(result.stderr, file=sys.stderr, end="")
        result.check_returncode()
    return result.stdout


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["deploy", "test", "release-gpus"])
    parser.add_argument("--context", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--transport", choices=["redis", "sql"], default="redis")
    parser.add_argument("--image")
    parser.add_argument("--storage-class", default="shared-vast")
    parser.add_argument("--pull-secret-from", default="weaton-dev/quay-wseaton-pull")
    parser.add_argument("--port", type=int, default=18100)
    parser.add_argument("--api-service", default="batch-gateway-api")
    parser.add_argument("--report", type=Path, default=Path("qualification.json"))
    parser.add_argument("--lines", type=int, default=256)
    parser.add_argument("--timeout", type=int, default=1200)
    parser.add_argument(
        "--scenario",
        action="append",
        choices=[
            "auth",
            "large-upload",
            "kill-batch-gateway-worker",
            "kill-llm-d-async",
            "kill-postgres",
            "kill-redis",
        ],
    )
    args = parser.parse_args()
    if args.lines < 64:
        parser.error("--lines must be at least 64 to allow fault injection")
    if args.transport == "sql" and "kill-redis" in (args.scenario or []):
        parser.error("kill-redis requires --transport redis")
    if args.command == "deploy" and (not args.image or "@sha256:" not in args.image):
        parser.error("deploy requires a digest-pinned --image")
    kc = ["kubectl", "--context", args.context, "--namespace", args.namespace]

    def k(*cmd, data=None):
        return run(*kc, *cmd, data=data)

    namespace = k(
        "get", "namespace", args.namespace, "--ignore-not-found", "-o", "json"
    )
    if namespace:
        if json.loads(namespace)["metadata"].get("labels", {}).get(LABEL) != "true":
            parser.error("refusing to modify a namespace not owned by this harness")
    elif args.command == "deploy":
        k("create", "namespace", args.namespace)
        k("label", "namespace", args.namespace, f"{LABEL}=true")
    else:
        parser.error("qualification namespace does not exist")

    if args.command == "release-gpus":
        print(k("scale", "deployment/vllm", "--replicas=0"))
        return

    if args.command == "deploy":
        print(
            run(
                "bash",
                str(E2E / "secrets.sh"),
                "--context",
                args.context,
                "--namespace",
                args.namespace,
                "--pull-secret-from",
                args.pull_secret_from,
            )
        )
        rendered = run(
            "bash",
            str(E2E / "run.sh"),
            "render",
            "--namespace",
            args.namespace,
            "--transport",
            args.transport,
            "--image",
            args.image,
        )
        docs = [
            d
            for d in yaml.safe_load_all(rendered)
            if d
            and d["metadata"].get("labels", {}).get("app.kubernetes.io/managed-by")
            != "Helm"
        ]
        for name in ("postgres", "seaweedfs", "redis"):
            if name == "redis" and args.transport != "redis":
                continue
            docs.insert(
                0,
                {
                    "apiVersion": "v1",
                    "kind": "PersistentVolumeClaim",
                    "metadata": {"name": f"{name}-data"},
                    "spec": {
                        "accessModes": ["ReadWriteOnce"],
                        "storageClassName": args.storage_class,
                        "resources": {"requests": {"storage": "20Gi"}},
                    },
                },
            )
        for doc in docs:
            if doc["kind"] != "Deployment":
                continue
            name = doc["metadata"]["name"]
            pod = doc["spec"]["template"]["spec"]
            if name in ("postgres", "seaweedfs", "redis"):
                doc["spec"]["strategy"] = {"type": "Recreate"}
                for volume in pod["volumes"]:
                    if volume["name"] == "data":
                        volume.pop("emptyDir", None)
                        volume["persistentVolumeClaim"] = {"claimName": f"{name}-data"}
            if name == "redis":
                options = pod["containers"][0]["args"]
                options[options.index("--appendonly") + 1] = "yes"
                options.extend(["--appendfsync", "always"])
            if name == "llm-d-async":
                # ConfigMap changes alone do not restart the dispatcher.
                doc["spec"]["template"]["metadata"].setdefault("annotations", {})[
                    "qualification-transport"
                ] = args.transport
        k("delete", "job/seaweedfs-bucket", "--ignore-not-found")
        print(k("apply", "-f", "-", data=yaml.safe_dump_all(docs)))
        for name in (
            "postgres",
            "seaweedfs",
            "vllm",
            "llm-d-async",
        ):
            print(f"Waiting for {name}", flush=True)
            print(k("rollout", "status", f"deployment/{name}", "--timeout=45m"))
        print(
            k(
                "wait",
                "--for=condition=complete",
                "job/seaweedfs-bucket",
                "--timeout=5m",
            )
        )
        repository, digest = args.image.split("@", 1)
        if ":" in repository.rsplit("/", 1)[-1]:
            repository = repository.rsplit(":", 1)[0]
        print(
            run(
                "helm",
                "upgrade",
                "--install",
                "batch-gateway",
                str(HERE.parent / "chart" / "batch-gateway"),
                "--kube-context",
                args.context,
                "--namespace",
                args.namespace,
                "-f",
                str(E2E / "gateway" / "values-common.yaml"),
                "-f",
                str(E2E / "gateway" / f"values-{args.transport}.yaml"),
                "--set-string",
                f"image.repository={repository}",
                "--set-string",
                f"image.digest={digest}",
                "--wait",
                "--timeout",
                "10m",
            )
        )
        return

    worker_config = yaml.safe_load(
        json.loads(k("get", "configmap", "batch-gateway-worker", "-o", "json"))["data"][
            "config.yaml"
        ]
    )
    if worker_config["worker"]["transport"]["kind"] != args.transport:
        parser.error("--transport does not match the deployed worker")
    for name in (
        "postgres",
        "seaweedfs",
        *(["redis"] if args.transport == "redis" else []),
    ):
        deployment = json.loads(k("get", f"deployment/{name}", "-o", "json"))
        volumes = deployment["spec"]["template"]["spec"]["volumes"]
        if not any(
            v["name"] == "data" and "persistentVolumeClaim" in v for v in volumes
        ):
            parser.error(f"{name} has no persistent data volume")
    token = base64.b64decode(
        json.loads(k("get", "secret", "e2e-proxy-token", "-o", "json"))["data"]["token"]
    ).decode()
    report = {
        "context": args.context,
        "namespace": args.namespace,
        "transport": args.transport,
        "api_service": args.api_service,
        "source_commit": run("git", "-C", str(HERE), "rev-parse", "HEAD").strip(),
        "started_at": time.time(),
        "scenarios": [],
    }
    pods = json.loads(k("get", "pods", "-o", "json"))["items"]
    report["images"] = [
        {
            "pod": p["metadata"]["name"],
            "containers": p.get("status", {}).get("containerStatuses", []),
        }
        for p in pods
    ]
    forward = subprocess.Popen(
        [*kc, "port-forward", f"service/{args.api_service}", f"{args.port}:8000"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def kill(name):
        selector = json.loads(k("get", f"deployment/{name}", "-o", "json"))["spec"][
            "selector"
        ]["matchLabels"]
        selected = json.loads(
            k(
                "get",
                "pods",
                "-l",
                ",".join(f"{key}={value}" for key, value in selector.items()),
                "-o",
                "json",
            )
        )["items"]
        names = [p["metadata"]["name"] for p in selected]
        if not names:
            raise RuntimeError(f"no pods found for {name}")
        # Force replacement on healthy nodes. This is a Pod crash drill, not a
        # node partition test: API deletion cannot prove a partitioned process stopped.
        k("delete", "pod", *names, "--grace-period=0", "--force", "--wait=true")
        return names

    try:
        time.sleep(3)
        if forward.poll() is not None:
            raise RuntimeError("port-forward failed")
        client = openai.OpenAI(
            base_url=f"http://127.0.0.1:{args.port}/v1",
            api_key="qualification",
            default_headers={
                "x-tenant-id": f"qual-{uuid.uuid4()}",
                "X-Gateway-Token": token,
            },
        )
        if not args.scenario or "auth" in args.scenario:
            for supplied_token in (None, "wrong-token"):
                headers = {"x-tenant-id": "qualification-unauthorized"}
                if supplied_token is not None:
                    headers["X-Gateway-Token"] = supplied_token
                with openai.OpenAI(
                    base_url=f"http://127.0.0.1:{args.port}/v1",
                    api_key="qualification",
                    default_headers=headers,
                ) as untrusted:
                    try:
                        untrusted.files.list()
                    except openai.AuthenticationError:
                        pass
                    else:
                        raise AssertionError(
                            "missing or incorrect proxy token was accepted"
                        )
            report["scenarios"].append({"name": "auth", "passed": True})
        if not args.scenario or "large-upload" in args.scenario:
            # Cross 32 MiB and verify the uploaded file without running inference.
            content = (b'{"padding":"' + b"x" * 1024 + b'"}\n') * 34000
            uploaded = client.files.create(
                file=("large.jsonl", content), purpose="batch"
            )
            downloaded = client.files.content(uploaded.id).read()
            if downloaded != content:
                raise AssertionError("large upload/download changed bytes")
            client.files.delete(uploaded.id)
            report["scenarios"].append(
                {"name": "large-upload", "bytes": len(content), "passed": True}
            )
        for target in (
            "batch-gateway-worker",
            "llm-d-async",
            "postgres",
            *(["redis"] if args.transport == "redis" else []),
        ):
            if args.scenario and f"kill-{target}" not in args.scenario:
                continue
            outcome = {
                "name": f"kill-{target}",
                "started_at": time.time(),
                "passed": False,
            }
            report["scenarios"].append(outcome)
            print(outcome["name"], flush=True)
            lines = [
                {
                    "custom_id": f"line-{i}",
                    "method": "POST",
                    "url": "/v1/chat/completions",
                    "body": {
                        "model": "difftest-model",
                        "messages": [
                            {
                                "role": "user",
                                "content": "Count slowly from one to one hundred.",
                            }
                        ],
                        "max_tokens": 128,
                    },
                }
                for i in range(args.lines)
            ]
            uploaded = client.files.create(
                file=("fault.jsonl", "\n".join(map(json.dumps, lines)).encode()),
                purpose="batch",
            )
            batch = client.batches.create(
                input_file_id=uploaded.id,
                endpoint="/v1/chat/completions",
                completion_window="24h",
            )
            outcome["batch_id"] = batch.id
            deadline = time.monotonic() + args.timeout
            while time.monotonic() < deadline:
                batch = client.batches.retrieve(batch.id)
                counts = batch.request_counts
                if (
                    batch.status == "in_progress"
                    and counts
                    and 0 < counts.completed < args.lines
                ):
                    break
                if batch.status in TERMINAL:
                    raise AssertionError("batch ended before fault could be injected")
                time.sleep(1)
            else:
                raise TimeoutError("no partially completed batch before fault")
            outcome["counts_at_fault"] = counts.model_dump()
            if target == "llm-d-async" and args.transport == "sql":
                claimed = int(
                    k(
                        "exec",
                        "deployment/postgres",
                        "--",
                        "psql",
                        "-U",
                        "postgres",
                        "-d",
                        "llm_d_async",
                        "-Atc",
                        "SELECT count(*) FROM async_requests WHERE dispatch_epoch > 0",
                    ).strip()
                )
                outcome["sql_claimed_at_fault"] = claimed
                if claimed == 0:
                    raise AssertionError("SQL dispatcher has no claimed requests")
            outcome["fault_at"] = time.time()
            outcome["killed_pods"] = kill(target)
            while time.monotonic() < deadline:
                try:
                    batch = client.batches.retrieve(batch.id)
                except openai.APIError:
                    time.sleep(2)
                    continue
                if batch.status in TERMINAL:
                    break
                time.sleep(2)
            else:
                raise TimeoutError("batch did not recover before deadline")
            outcome["final_batch"] = batch.model_dump()
            if batch.status != "completed" or not batch.output_file_id:
                raise AssertionError(f"unexpected final status {batch.status}")
            output = [
                json.loads(line)
                for line in client.files.content(batch.output_file_id).text.splitlines()
            ]
            expected = [line["custom_id"] for line in lines]
            if [line["custom_id"] for line in output] != expected:
                raise AssertionError("output missing, duplicated, or reordered IDs")
            if any(
                line.get("error") or line["response"]["status_code"] != 200
                for line in output
            ):
                raise AssertionError("output contains unsuccessful responses")
            if (
                batch.request_counts.completed != args.lines
                or batch.request_counts.failed != 0
            ):
                raise AssertionError("inconsistent request counts")
            outcome.update(passed=True, finished_at=time.time())
            print(f"Passed {outcome['name']}", flush=True)
    except Exception as exc:
        report["error"] = str(exc)
        raise
    finally:
        forward.terminate()
        forward.wait(timeout=10)
        report["finished_at"] = time.time()
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    main()
