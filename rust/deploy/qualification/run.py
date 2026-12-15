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
# Reuse the qualification PostgreSQL image for ps, sh and kill. The helper has
# no host namespaces or mounts; CAP_KILL only reaches processes in its Pod.
KILL_IMAGE = "docker.io/library/postgres@sha256:ab47a724d0e37131ac950b98ff2beeb3fdb3bfcc592d73c6cc4b4e7626649671"
PROCESS_NAMES = {
    "batch-gateway-worker": "batch-gateway",
    "llm-d-async": "llm-d-async",
    "postgres": "postgres",
    "redis": "valkey-server",
    "seaweedfs": "weed",
}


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
            "kill-seaweedfs",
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
        "context": "qualification-cluster",  # Keep local kubeconfig names out of published evidence.
        "namespace": args.namespace,
        "transport": args.transport,
        "api_service": args.api_service,
        "source_commit": run("git", "-C", str(HERE), "rev-parse", "HEAD").strip(),
        "started_at": time.time(),
        "fault_method": "SIGKILL, verified exit 137, then in-place container restart",
        "kill_helper_image": KILL_IMAGE,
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

    process_namespaces = {}

    def prepare_kill(name):
        deployment = json.loads(k("get", f"deployment/{name}", "-o", "json"))
        process_namespaces[name] = deployment["spec"]["template"]["spec"].get(
            "shareProcessNamespace"
        )
        # With a shared namespace the application is not PID 1: a helper can
        # SIGKILL it without Linux's namespace-init signal restrictions.
        k(
            "patch",
            f"deployment/{name}",
            "--type=merge",
            "-p",
            json.dumps(
                {"spec": {"template": {"spec": {"shareProcessNamespace": True}}}}
            ),
        )
        k("rollout", "status", f"deployment/{name}", "--timeout=3m")
        selector = deployment["spec"]["selector"]["matchLabels"]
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
        selected = [p for p in selected if not p["metadata"].get("deletionTimestamp")]
        if not selected:
            raise RuntimeError(f"no pods found for {name}")
        prepared = []
        for pod in selected:
            pod_name = pod["metadata"]["name"]
            container = pod["spec"]["containers"][0]["name"]
            helper = f"qualification-kill-{uuid.uuid4().hex[:8]}"
            k(
                "patch",
                "pod",
                pod_name,
                "--subresource=ephemeralcontainers",
                "--type=strategic",
                "-p",
                json.dumps(
                    {
                        "spec": {
                            "ephemeralContainers": [
                                {
                                    "name": helper,
                                    "image": KILL_IMAGE,
                                    "command": ["sleep", "3600"],
                                    "securityContext": {
                                        "runAsUser": 0,
                                        "runAsGroup": 0,
                                        "runAsNonRoot": False,
                                        "allowPrivilegeEscalation": False,
                                        "readOnlyRootFilesystem": True,
                                        "capabilities": {
                                            "drop": ["ALL"],
                                            "add": ["KILL"],
                                        },
                                    },
                                }
                            ]
                        }
                    }
                ),
            )
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                current = json.loads(k("get", "pod", pod_name, "-o", "json"))
                if any(
                    s["name"] == helper and "running" in s["state"]
                    for s in current["status"].get("ephemeralContainerStatuses", [])
                ):
                    break
                time.sleep(1)
            else:
                raise TimeoutError(f"kill helper did not start in {pod_name}")
            processes = k(
                "exec", pod_name, "-c", helper, "--", "ps", "-eo", "pid,ppid,comm"
            )
            candidates = [
                int(pid)
                for pid, parent, comm in (
                    line.split() for line in processes.splitlines()[1:]
                )
                if parent == "0" and comm == PROCESS_NAMES[name] and int(pid) > 1
            ]
            if len(candidates) != 1:
                raise RuntimeError(
                    f"expected one main process for {pod_name}: {processes}"
                )
            status = next(
                s
                for s in current["status"]["containerStatuses"]
                if s["name"] == container
            )
            prepared.append(
                {
                    "pod": pod_name,
                    "uid": pod["metadata"]["uid"],
                    "container": container,
                    "container_id": status["containerID"],
                    "helper": helper,
                    "pid": candidates[0],
                }
            )
        return prepared

    def kill(prepared):
        for target in prepared:
            current = json.loads(k("get", "pod", target["pod"], "-o", "json"))
            status = next(
                s
                for s in current["status"]["containerStatuses"]
                if s["name"] == target["container"]
            )
            if (
                current["metadata"]["uid"] != target["uid"]
                or status["containerID"] != target["container_id"]
            ):
                raise RuntimeError("target restarted before fault injection")
            k(
                "exec",
                target["pod"],
                "-c",
                target["helper"],
                "--",
                "sh",
                "-c",
                'kill -9 "$1"',
                "qualification-kill",
                str(target["pid"]),
            )
        for target in prepared:
            deadline = time.monotonic() + 60
            while time.monotonic() < deadline:
                current = json.loads(k("get", "pod", target["pod"], "-o", "json"))
                status = next(
                    s
                    for s in current["status"]["containerStatuses"]
                    if s["name"] == target["container"]
                )
                terminated = status.get("lastState", {}).get("terminated") or status[
                    "state"
                ].get("terminated")
                if (
                    terminated
                    and terminated.get("containerID") == target["container_id"]
                ):
                    if terminated["exitCode"] != 137:
                        raise AssertionError(
                            f"target did not exit from SIGKILL: {terminated}"
                        )
                    target["termination"] = terminated
                    break
                time.sleep(1)
            else:
                raise TimeoutError(f"SIGKILL was not confirmed for {target['pod']}")
        # Let the kubelet restart in place. Force-deleting after a restart can
        # overlap two database processes on the same persistent volume.
        return [target["pod"] for target in prepared]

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
            "seaweedfs",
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
            prepared = prepare_kill(target)
            outcome["kill_targets"] = prepared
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
            fault_started = time.monotonic()
            outcome["killed_pods"] = kill(prepared)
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
                or batch.request_counts.total != args.lines
            ):
                raise AssertionError("inconsistent request counts")
            outcome["output_verified_at"] = time.time()
            outcome["recovery_seconds"] = time.monotonic() - fault_started
            # A completed batch alone does not prove the killed component came
            # back. Require a different, running container to be ready as well.
            for crashed in prepared:
                k(
                    "wait",
                    "pod",
                    crashed["pod"],
                    "--for=condition=Ready",
                    "--timeout=2m",
                )
                recovered = json.loads(k("get", "pod", crashed["pod"], "-o", "json"))
                status = next(
                    s
                    for s in recovered["status"]["containerStatuses"]
                    if s["name"] == crashed["container"]
                )
                if (
                    not status["ready"]
                    or "running" not in status["state"]
                    or status["containerID"] == crashed["container_id"]
                ):
                    raise AssertionError(
                        "crashed container did not restart and become ready"
                    )
                crashed["restarted_container_id"] = status["containerID"]
            outcome.update(passed=True, finished_at=time.time())
            print(f"Passed {outcome['name']}", flush=True)
    except Exception as exc:
        report["error"] = str(exc)
        raise
    finally:
        forward.terminate()
        forward.wait(timeout=10)
        for name, original in process_namespaces.items():
            try:
                k(
                    "patch",
                    f"deployment/{name}",
                    "--type=merge",
                    "-p",
                    json.dumps(
                        {
                            "spec": {
                                "template": {
                                    "spec": {"shareProcessNamespace": original}
                                }
                            }
                        }
                    ),
                )
                # If sharing was already enabled, patching it back is a no-op.
                # Still replace the Pods gracefully to remove ephemeral helpers.
                if original:
                    k("rollout", "restart", f"deployment/{name}")
                k("rollout", "status", f"deployment/{name}", "--timeout=3m")
            except Exception as exc:
                report.setdefault("cleanup_errors", []).append(str(exc))
        report["finished_at"] = time.time()
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2) + "\n")
        if report.get("cleanup_errors"):
            raise RuntimeError(
                "failed to restore qualification deployments; see report"
            )


if __name__ == "__main__":
    main()
