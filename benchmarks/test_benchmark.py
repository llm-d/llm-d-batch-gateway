import argparse
import os
import unittest
from unittest import mock

from benchmarks import benchmark


class ManagedSetupEnvironmentTest(unittest.TestCase):
    """The model server must be started with the model the run requests.

    --model is what every request in the run names, so it has to reach setup.sh as
    MODEL; before this the model server was deployed with setup.sh's own default
    while the client asked for something else.
    """

    def _setup_env(self, extra_env=None):
        args = argparse.Namespace(
            context="test-context",
            model="Qwen/Qwen3-0.6B",
            ghcr_user="",
            ghcr_token="",
            router_repo="",
            prometheus_release="",
            prometheus_namespace="",
        )
        with mock.patch.dict(os.environ, extra_env or {}, clear=False), mock.patch.object(
            benchmark.subprocess, "run"
        ) as run:
            run.return_value.returncode = 0
            benchmark._managed_setup(args, 2)
            return run.call_args.kwargs["env"]

    def test_model_reaches_the_model_server(self):
        env = self._setup_env()
        self.assertEqual(env["MODEL"], "Qwen/Qwen3-0.6B")

    def test_scenario_and_namespace_still_flow(self):
        env = self._setup_env()
        self.assertEqual(env["SCENARIO"], "2")
        self.assertEqual(env["MODE"], "gpu")
        self.assertEqual(env["KUBE_CONTEXT"], "test-context")

    def test_model_revision_is_passed_through_when_set(self):
        env = self._setup_env({"MODEL_REVISION": "c9340e6f3"})
        self.assertEqual(env["MODEL_REVISION"], "c9340e6f3")

    def test_no_model_in_the_environment_keeps_the_setup_default(self):
        args = argparse.Namespace(
            context="test-context",
            model="",
            ghcr_user="",
            ghcr_token="",
            router_repo="",
            prometheus_release="",
            prometheus_namespace="",
        )
        with mock.patch.dict(os.environ, {"MODEL": ""}, clear=False), mock.patch.object(
            benchmark.subprocess, "run"
        ) as run:
            run.return_value.returncode = 0
            benchmark._managed_setup(args, 2)
            # Never a stale or invented model: empty (or absent) is what setup.sh
            # reads as "use your default", via ${MODEL:-...}.
            self.assertEqual(run.call_args.kwargs["env"].get("MODEL", ""), "")


class FlowControlMetricsTest(unittest.TestCase):
    def test_metric_families_in_shared_prometheus(self):
        namespace = "batch-bench-s4"
        selector = f'{{namespace="{namespace}"}}'
        queries = {
            prefix: [
                f"avg({prefix}_flow_control_pool_saturation{selector})",
                f"sum by (priority) ({prefix}_flow_control_queue_size{selector})",
                f"sum({prefix}_flow_control_queue_size{selector})",
            ]
            for prefix in ("llm_d_epp", "inference_extension")
        }
        current = queries["llm_d_epp"]
        legacy = queries["inference_extension"]

        def series(value):
            return [{"values": [[0, str(value)]]}]

        for current_in_namespace in (True, False):
            with self.subTest(current_in_namespace=current_in_namespace):
                # Both families exist in the shared Prometheus. In the fallback
                # case, the current family is only in another namespace.
                responses = {
                    current[0]: series(0.25) if current_in_namespace else [],
                    current[1]: (
                        [{"metric": {"priority": "-1"}, "values": [[0, "3"]]}]
                        if current_in_namespace else []
                    ),
                    current[2]: series(4) if current_in_namespace else [],
                    legacy[0]: series(0.75),
                    legacy[1]: [{"metric": {"priority": "-1"}, "values": [[0, "30"]]}],
                    legacy[2]: series(40),
                }
                with mock.patch.object(benchmark, "query_prometheus") as query:
                    query.side_effect = lambda _ctx, _ns, promql, _start, _end: responses[promql]
                    metrics = benchmark.collect_flow_control_metrics(
                        "test-context", namespace, mock.sentinel.start, mock.sentinel.end
                    )

                selected = current if current_in_namespace else legacy
                expected_queries = selected if current_in_namespace else [current[0], *legacy]
                self.assertEqual(expected_queries, [call.args[2] for call in query.call_args_list])
                self.assertEqual(
                    0.25 if current_in_namespace else 0.75,
                    metrics["flow_control_saturation_avg"],
                )
                self.assertEqual(
                    3 if current_in_namespace else 30,
                    metrics["queue_size_priority_-1_avg"],
                )
                self.assertEqual(
                    4 if current_in_namespace else 40,
                    metrics["flow_control_queue_size_avg"],
                )

    @mock.patch.object(benchmark, "query_prometheus", return_value=[])
    def test_defaults_to_current_family_when_saturation_is_missing(self, query):
        benchmark.collect_flow_control_metrics(
            "test-context", "batch-bench-s4", mock.sentinel.start, mock.sentinel.end
        )
        self.assertEqual(
            [
                'avg(llm_d_epp_flow_control_pool_saturation{namespace="batch-bench-s4"})',
                'avg(inference_extension_flow_control_pool_saturation{namespace="batch-bench-s4"})',
                'sum by (priority) (llm_d_epp_flow_control_queue_size{namespace="batch-bench-s4"})',
                'sum(llm_d_epp_flow_control_queue_size{namespace="batch-bench-s4"})',
            ],
            [call.args[2] for call in query.call_args_list],
        )
