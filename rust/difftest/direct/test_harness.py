"""Regression guards for the differential oracle and fixture teardown."""
import copy
import http.client
import json
import threading
import unittest

import run


class HarnessTests(unittest.TestCase):
    def test_backend_closes_idle_keepalive_before_joining_threads(self):
        backend = run.Backend()
        connection = http.client.HTTPConnection("127.0.0.1", backend.server.server_port)
        closer = threading.Thread(target=backend.close)
        try:
            connection.request("POST", "/v1/completions", json.dumps({"prompt": "idle"}))
            response = connection.getresponse()
            self.assertEqual(response.status, 200)
            response.read()
            closer.start()
            closer.join(timeout=3)
            self.assertFalse(closer.is_alive(), "fixture teardown waited for client to close its socket")
        finally:
            connection.close()
            if closer.ident is None:
                closer.start()
            closer.join(timeout=3)

    def test_comparison_rejects_unexpected_drift_and_stale_exceptions(self):
        original = {"name": "case", "go": {"normalized": {"status": "completed", "calls": 1}},
                    "rust": {"normalized": {"status": "expired", "calls": 1}}}
        exception = {"case": "case", "path": "/status", "left": "completed", "right": "expired", "reason": "fixture"}
        run.compare(copy.deepcopy(original), [exception])
        for name in ["extra-difference", "wrong-value", "stale-exception", "wrong-case"]:
            with self.subTest(name=name):
                entry = copy.deepcopy(original)
                if name == "extra-difference":
                    entry["rust"]["normalized"]["calls"] = 2
                elif name == "wrong-value":
                    entry["rust"]["normalized"]["status"] = "failed"
                elif name == "stale-exception":
                    entry["rust"]["normalized"]["status"] = "completed"
                else:
                    entry["name"] = "other-case"
                with self.assertRaises(AssertionError):
                    run.compare(entry, [exception])


if __name__ == "__main__":
    unittest.main()
