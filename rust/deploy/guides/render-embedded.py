#!/usr/bin/env python3
"""Render a guide's embedded API from `helm get values --all --output json`.

Writes a Kubernetes List to stdout. Does not contact Kubernetes or read secrets.
The guide uses the chart's existing worker/GC release and secret mounts.
"""

import argparse
import copy
import hashlib
import json
from pathlib import Path


def render(values, mode, image, namespace, *, policy=None, budget=None):
    if (policy is None) != (budget is None) or (policy is not None and mode != "praxis"):
        raise ValueError("--policy and --budget must be used together in praxis mode")
    if budget is not None and set(budget) != {"policy_identity", "batch_quota"}:
        raise ValueError("budget must contain exactly policy_identity and batch_quota")
    config = values["config"]
    shared = {key: copy.deepcopy(config[key]) for key in
              ("tenancy", "postgres", "store", "files", "batches", "sealing")
              if key in config}
    shared["api"] = {key: value for key, value in config.get("api", {}).items()
                     if key in ("request_timeout", "max_json_body_bytes")}
    name = f"batch-{mode}"
    if mode == "praxis":
        filters = [{"filter": "request_id"}, {"filter": "trace_context"}]
        if policy is not None:
            filters.append({"filter": "policy", "config_path": "/etc/batch-proxy/policy.yaml"})
            shared.pop("tenancy", None)
            shared.update(copy.deepcopy(budget))
        for kind in ("files", "batches"):
            filters.append({"filter": f"batch_gateway_{kind}",
                            "conditions": [{"when": {"path_prefix": f"/v1/{kind}"}}],
                            **copy.deepcopy(shared)})
        filters.append({"filter": "static_response", "status": 404,
                        "headers": [{"name": "content-type", "value": "application/json"}],
                        "body": '{"error":"not found"}'})
        files = shared.get("files", {})
        ceiling = files.get("max_file_bytes", 209715200) + files.get("max_form_overhead_bytes", 65536)
        proxy = {
            "admin": {"metrics_address": "127.0.0.1:9901"},
            "body_limits": {"max_request_bytes": ceiling, "max_buffer_bytes": ceiling,
                            "max_response_bytes": 1073741824},
            "listeners": [{"name": "api", "address": "0.0.0.0:8000", "filter_chains": ["api"]}],
            "filter_chains": [{"name": "api", "filters": filters}],
        }
        args = ["-c", "/etc/batch-proxy/config.json"]
    else:
        proxy = {
            "admin": {"address": {"socket_address": {"address": "127.0.0.1", "port_value": 9901}}},
            "static_resources": {"listeners": [{
                "name": "batch", "address": {"socket_address": {"address": "0.0.0.0", "port_value": 8000}},
                "filter_chains": [{"filters": [{
                    "name": "envoy.filters.network.http_connection_manager",
                    "typed_config": {
                        "@type": "type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
                        "stat_prefix": "batch", "stream_idle_timeout": "600s",
                        "route_config": {"name": "batch", "virtual_hosts": [{
                            "name": "batch", "domains": ["*"], "routes": [{
                                "match": {"prefix": "/"}, "direct_response": {"status": 404},
                            }],
                        }]},
                        "http_filters": [{
                            "name": "envoy.filters.http.dynamic_modules",
                            "typed_config": {
                                "@type": "type.googleapis.com/envoy.extensions.filters.http.dynamic_modules.v3.DynamicModuleFilter",
                                "dynamic_module_config": {"name": "envoy_batch_filters"},
                                "filter_name": "batch_gateway",
                                "filter_config": {"@type": "type.googleapis.com/google.protobuf.StringValue",
                                                  "value": json.dumps(shared)},
                            },
                        }, {"name": "envoy.filters.http.router", "typed_config": {
                            "@type": "type.googleapis.com/envoy.extensions.filters.http.router.v3.Router",
                        }}],
                    },
                }]}],
            }]},
        }
        args = ["-c", "/etc/batch-proxy/config.json", "--log-level", "info"]

    mounts = [{"name": "config", "mountPath": "/etc/batch-proxy", "readOnly": True}]
    volumes = [{"name": "config", "configMap": {"name": name}}]
    env = []
    for index, (variable, ref) in enumerate(values["secretFiles"].items()):
        # API filters do not open the inference transport.
        if variable.startswith("BATCH_GATEWAY_WORKER_"):
            continue
        volume = f"credential-{index}"
        path = f"{values['secretMountPath']}/{variable}"
        volumes.append({"name": volume, "secret": {"secretName": ref["secretName"],
                        "defaultMode": 288, "items": [{"key": ref["key"], "path": "value"}]}})
        mounts.append({"name": volume, "mountPath": path, "readOnly": True})
        env.append({"name": f"{variable}_FILE", "value": f"{path}/value"})
    if policy is None:
        token = values["proxyToken"]
        if not token["secretName"]:
            raise ValueError("set proxyToken.secretName; this guide keeps tenant authentication enabled")
        volumes.append({"name": "proxy-token", "secret": {"secretName": token["secretName"], "defaultMode": 288}})
        mounts.append({"name": "proxy-token", "mountPath": token["mountPath"], "readOnly": True})
        env.append({"name": "BATCH_GATEWAY_PROXY_TOKEN_FILE", "value": f"{token['mountPath']}/{token['key']}"})
    sealing = values["sealing"]
    volumes.append({"name": "sealing", "secret": {"secretName": sealing["secretName"], "defaultMode": 288}})
    mounts.append({"name": "sealing", "mountPath": sealing["mountPath"], "readOnly": True})
    volumes.append({"name": "tmp", "emptyDir": {}})
    mounts.append({"name": "tmp", "mountPath": "/tmp"})
    labels = {"app.kubernetes.io/name": name, "app.kubernetes.io/part-of": "batch-gateway-guide"}
    meta = {"name": name, "namespace": namespace, "labels": labels}
    pod = {
        "automountServiceAccountToken": False,
        "securityContext": values["podSecurityContext"],
        "terminationGracePeriodSeconds": 60,
        "containers": [{"name": "api", "image": image, "args": args, "env": env,
                        "ports": [{"name": "api", "containerPort": 8000}],
                        "resources": {"requests": {"cpu": "250m", "memory": "256Mi"},
                                      "limits": {"memory": "2Gi"}},
                        "securityContext": values["securityContext"],
                        "startupProbe": {"tcpSocket": {"port": "api"}, "periodSeconds": 2, "failureThreshold": 60},
                        "readinessProbe": {"tcpSocket": {"port": "api"}, "periodSeconds": 5},
                        "volumeMounts": mounts}],
        "volumes": volumes,
    }
    if values.get("imagePullSecrets"):
        pod["imagePullSecrets"] = values["imagePullSecrets"]
    data = {"config.json": json.dumps(proxy, indent=2)}
    if policy is not None:
        data["policy.yaml"] = policy
    return {"apiVersion": "v1", "kind": "List", "items": [
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": meta,
         "data": data},
        {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": meta,
         "spec": {"replicas": 1, "selector": {"matchLabels": labels},
                  "template": {"metadata": {"labels": labels, "annotations": {
                      "checksum/config": hashlib.sha256(json.dumps(data, sort_keys=True).encode()).hexdigest()}},
                      "spec": pod}}},
        {"apiVersion": "v1", "kind": "Service", "metadata": meta,
         "spec": {"type": "ClusterIP", "selector": labels,
                  "ports": [{"name": "api", "port": 8000, "targetPort": "api"}]}},
    ]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("praxis", "envoy"))
    parser.add_argument("--values", required=True, type=Path)
    parser.add_argument("--image", required=True)
    parser.add_argument("--namespace", required=True)
    parser.add_argument("--policy", type=Path)
    parser.add_argument("--budget", type=Path)
    args = parser.parse_args()
    values = json.loads(args.values.read_text())
    print(json.dumps(render(values, args.mode, args.image, args.namespace,
                            policy=args.policy.read_text() if args.policy else None,
                            budget=json.loads(args.budget.read_text()) if args.budget else None), indent=2))


if __name__ == "__main__":
    main()
