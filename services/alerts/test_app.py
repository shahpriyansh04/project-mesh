"""Tests for the alerts service. Run: python -m unittest discover services/alerts"""

from __future__ import annotations

import http.client
import json
import threading
import unittest
from typing import Any
from unittest import mock

import app


class AlertsTest(unittest.TestCase):
    def setUp(self) -> None:
        patch = mock.patch.object(app, "log")
        self.log = patch.start()
        self.addCleanup(patch.stop)
        self.server = app.Server(("127.0.0.1", 0))
        thread = threading.Thread(target=self.server.serve_forever)
        thread.start()

        def stop() -> None:
            self.server.shutdown()
            self.server.server_close()
            thread.join()

        self.addCleanup(stop)

    def call(self, method: str, path: str, body: Any = None) -> tuple[int, Any]:
        connection = http.client.HTTPConnection("127.0.0.1", self.server.server_port, timeout=10)
        try:
            connection.request(method, path, body if body is None else json.dumps(body))
            response = connection.getresponse()
            return response.status, json.loads(response.read())
        finally:
            connection.close()

    def test_repeated_alert_is_kept_once(self) -> None:
        alert = {"service": "payments", "method": "POST", "path": "/", "key": "k1", "reason": "timeout"}
        for _ in range(2):
            self.assertEqual(self.call("POST", "/payment-unknown", alert)[0], 202)
        self.call("POST", "/payment-unknown", {**alert, "key": "k2"})
        _, listed = self.call("GET", "/")
        self.assertEqual([a["key"] for a in listed["alerts"]], ["k1", "k2"])
        self.assertNotIn("k1", str(self.log.call_args_list))

    def test_other_requests(self) -> None:
        self.assertEqual(self.call("GET", "/health")[0], 200)
        self.assertEqual(self.call("POST", "/payment-unknown", [])[0], 400)
        self.assertEqual(self.call("POST", "/other", {})[0], 404)
        self.assertEqual(self.call("GET", "/other")[0], 404)


if __name__ == "__main__":
    unittest.main()
