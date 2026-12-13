# /// script
# requires-python = ">=3.12"
# dependencies = ["PyYAML==6.0.3"]
# ///
"""Test the actual Helm-rendered rules: uv run test-rules.py [--docker]."""

import argparse
import os
import subprocess
import tempfile
from pathlib import Path

import yaml

CHART = Path(__file__).resolve().parents[1] / "chart/batch-gateway"
PROMETHEUS_IMAGE = "prom/prometheus:v3.9.1"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--docker", action="store_true")
    args = parser.parse_args()
    rendered = subprocess.check_output(
        [
            "helm",
            "template",
            "rel",
            str(CHART),
            "--namespace",
            "ns",
            "--set",
            "prometheusRule.enabled=true",
            "--show-only",
            "templates/prometheusrule.yaml",
        ],
        text=True,
    )
    rules = yaml.safe_load(rendered)["spec"]
    by_name = {r["alert"]: r for r in rules["groups"][0]["rules"]}
    scope = 'namespace="ns",service="rel-batch-gateway-observability",instance="gc-1"'

    def series(metric, values, labels="", target=scope):
        return {
            "series": f"batch_gateway_{metric}{{{target}{labels}}}",
            "values": values,
        }

    fresh = series("progress_last_success_timestamp_seconds", "0+30x80")
    metrics = [
        (
            "UnownedBatches",
            "oldest_unowned_age_seconds",
            ',status="in_progress"',
            {"status": "in_progress"},
        ),
        (
            "ProgressStalled",
            "oldest_progress_age_seconds",
            ',status="in_progress"',
            {"status": "in_progress"},
        ),
        (
            "DeadlineExceeded",
            "overdue_batches",
            ',status="in_progress"',
            {"status": "in_progress"},
        ),
        (
            "FileCleanupLag",
            "oldest_cleanup_age_seconds",
            ',reason="deletion"',
            {"reason": "deletion"},
        ),
        (
            "GCSweepStalled",
            "gc_last_success_timestamp_seconds",
            ',sweep="files"',
            {"sweep": "files"},
        ),
    ]
    tests = []

    def case(name, inputs, expected=None, when="30m"):
        expected = expected or {}
        checks = []
        for alert, rule in by_name.items():
            exp = []
            if alert in expected:
                exp = [
                    {
                        "exp_labels": rule["labels"] | expected[alert],
                        "exp_annotations": rule["annotations"],
                    }
                ]
            checks.append({"eval_time": when, "alertname": alert, "exp_alerts": exp})
        tests.append(
            {
                "name": name,
                "interval": "30s",
                "input_series": inputs,
                "alert_rule_test": checks,
            }
        )

    healthy = [fresh] + [
        series(metric, "0+30x80" if name == "GCSweepStalled" else "0x80", labels)
        for name, metric, labels, _ in metrics
    ]
    case("idle is healthy", healthy)
    case(
        "missing snapshots raise availability only",
        [],
        {"BatchGatewayProgressUnavailable": {}},
    )
    case(
        "failed collections retain stale values but only availability fires",
        [series("progress_last_success_timestamp_seconds", "0x80")]
        + [series(metric, "3000x80", labels) for _, metric, labels, _ in metrics],
        {"BatchGatewayProgressUnavailable": {}},
    )
    for name, metric, labels, extra in metrics:
        bad = "0x80" if name == "GCSweepStalled" else "3000x80"
        case(
            name + " fires",
            [fresh, series(metric, bad, labels)],
            {"BatchGateway" + name: extra},
        )
        recovered = "0x30 930+30x49" if name == "GCSweepStalled" else "3000x30 0x49"
        case(name + " resolves", [fresh, series(metric, recovered, labels)])
        # A replica that cannot refresh must not hide or manufacture progress.
        stale = scope.replace("gc-1", "gc-2")
        case(
            name + " ignores stale replica",
            healthy
            + [
                series("progress_last_success_timestamp_seconds", "0x80", target=stale),
                series(metric, bad, labels, stale),
            ],
        )
    case(
        "pending work is not immediately firing",
        [
            fresh,
            series("oldest_progress_age_seconds", "3000x80", ',status="in_progress"'),
        ],
        when="4m30s",
    )
    case(
        "normal five minute recovery stays below progress threshold",
        [
            fresh,
            series(
                "oldest_progress_age_seconds", "0+30x10 0x69", ',status="in_progress"'
            ),
        ],
        when="5m",
    )
    case(
        "another namespace cannot trigger this release",
        healthy
        + [
            series(
                "oldest_progress_age_seconds",
                "3000x80",
                ',status="in_progress"',
                scope.replace('"ns"', '"foreign"'),
            )
        ],
    )
    case(
        "fresh replicas produce one alert",
        [
            fresh,
            series(
                "progress_last_success_timestamp_seconds",
                "0+30x80",
                target=scope.replace("gc-1", "gc-2"),
            ),
            series("oldest_progress_age_seconds", "3000x80", ',status="in_progress"'),
            series(
                "oldest_progress_age_seconds",
                "3000x80",
                ',status="in_progress"',
                scope.replace("gc-1", "gc-2"),
            ),
        ],
        {"BatchGatewayProgressStalled": {"status": "in_progress"}},
    )
    with tempfile.TemporaryDirectory(prefix="batch-progress-rules-") as directory:
        path = Path(directory)
        (path / "rules.yaml").write_text(yaml.safe_dump(rules))
        (path / "tests.yaml").write_text(
            yaml.safe_dump(
                {
                    "rule_files": ["rules.yaml"],
                    "evaluation_interval": "30s",
                    "tests": tests,
                }
            )
        )
        cmd = (
            [
                "docker",
                "run",
                "--rm",
                "--user",
                f"{os.getuid()}:{os.getgid()}",
                "-v",
                f"{path}:/tests:ro",
                "-w",
                "/tests",
                "--entrypoint",
                "/bin/promtool",
                PROMETHEUS_IMAGE,
            ]
            if args.docker
            else ["promtool"]
        )
        subprocess.run([*cmd, "check", "rules", "rules.yaml"], cwd=path, check=True)
        subprocess.run([*cmd, "test", "rules", "tests.yaml"], cwd=path, check=True)
    print(f"Validated {len(by_name)} alerts in {len(tests)} scenarios")


if __name__ == "__main__":
    main()
