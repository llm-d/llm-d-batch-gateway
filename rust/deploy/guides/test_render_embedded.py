"""Contract checks for the policy-authenticated deployment guide."""

import copy
import importlib.util
import json
from pathlib import Path
import unittest

SPEC = importlib.util.spec_from_file_location("render_embedded", Path(__file__).with_name("render-embedded.py"))
RENDER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RENDER)


class PolicyGuide(unittest.TestCase):
    def setUp(self):
        self.values = {
            "config": {"tenancy": {"default_tenant": "legacy"}, "files": {"max_file_bytes": 100}},
            "secretFiles": {}, "secretMountPath": "/secrets",
            "proxyToken": {"secretName": "proxy", "mountPath": "/proxy", "key": "token"},
            "sealing": {"secretName": "sealing", "mountPath": "/sealing"},
            "podSecurityContext": {}, "securityContext": {},
        }
        self.budget = json.loads(Path(__file__).with_name("praxis-quota").joinpath("budget.json").read_text())
        self.policy = Path(__file__).with_name("praxis-quota").joinpath("policy.yaml").read_text()

    def render(self, **kwargs):
        return RENDER.render(self.values, "praxis", "example:tag", "test", **kwargs)

    def test_policy_precedes_both_adapters_and_removes_legacy_tenant_auth(self):
        original = copy.deepcopy(self.values)
        result = self.render(policy=self.policy, budget=self.budget)
        cm, deployment, _ = result["items"]
        filters = json.loads(cm["data"]["config.json"])["filter_chains"][0]["filters"]
        self.assertEqual(filters[2]["filter"], "policy")
        self.assertEqual(cm["data"]["policy.yaml"], self.policy)
        for item in filters[3:5]:
            self.assertNotIn("tenancy", item)
            self.assertEqual(item["policy_identity"], self.budget["policy_identity"])
            self.assertEqual(item["batch_quota"], self.budget["batch_quota"])
        pod = deployment["spec"]["template"]["spec"]
        self.assertNotIn("proxy-token", [v["name"] for v in pod["volumes"]])
        self.assertNotIn("BATCH_GATEWAY_PROXY_TOKEN_FILE", [e["name"] for e in pod["containers"][0]["env"]])
        self.assertEqual(self.values, original)

    def test_policy_changes_roll_the_deployment_and_legacy_render_still_uses_token(self):
        def checksum(policy):
            result = self.render(policy=policy, budget=self.budget)
            return result["items"][1]["spec"]["template"]["metadata"]["annotations"]["checksum/config"]
        self.assertNotEqual(checksum(self.policy), checksum(self.policy + "\n# updated\n"))
        legacy = self.render()
        pod = legacy["items"][1]["spec"]["template"]["spec"]
        self.assertIn("proxy-token", [v["name"] for v in pod["volumes"]])

    def test_partial_or_wrong_mode_options_fail_closed(self):
        for options in ({"policy": self.policy}, {"budget": self.budget}, {"policy": self.policy, "budget": {}}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.render(**options)
        with self.assertRaises(ValueError):
            RENDER.render(self.values, "envoy", "example:tag", "test", policy=self.policy, budget=self.budget)


if __name__ == "__main__":
    unittest.main()
