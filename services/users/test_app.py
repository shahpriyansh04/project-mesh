"""Tests for the users service. Run: python -m unittest discover services/users"""

from __future__ import annotations

import http.client
import json
import threading
import unittest
from typing import Any

import app


class UsersTest(unittest.TestCase):
    def setUp(self) -> None:
        self.server = self.start()
        self.log, app.log = app.log, lambda *_, **__: None
        self.addCleanup(lambda: setattr(app, "log", self.log))

    def start(self) -> app.Server:
        server = app.Server(("127.0.0.1", 0))
        thread = threading.Thread(target=server.serve_forever)
        thread.start()

        def stop() -> None:
            server.shutdown()
            server.server_close()
            thread.join()

        self.addCleanup(stop)
        return server

    def call(self, method: str, path: str, body: Any = None, server: app.Server | None = None,
             **headers: str) -> tuple[int, Any]:
        port = (server or self.server).server_port
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        try:
            data = body if body is None or isinstance(body, bytes) else json.dumps(body)
            named = {name.replace("_", "-"): value for name, value in headers.items()}
            connection.request(method, path, data, named)
            response = connection.getresponse()
            raw = response.read()
            return response.status, json.loads(raw) if raw else None
        finally:
            connection.close()

    def test_users(self) -> None:
        self.assertEqual(self.call("GET", "/health"), (200, {"status": "ok"}))
        self.assertEqual(self.call("GET", "/1"), (200, {"id": "1", "name": "Ada"}))
        self.assertEqual(self.call("GET", "/99")[0], 404)
        status, user = self.call("POST", "/", {"name": "Barbara"})
        self.assertEqual((status, user["name"]), (201, "Barbara"))
        self.assertIn(user, self.call("GET", "/?page=1")[1]["users"])
        self.assertEqual(self.call("HEAD", "/"), (200, None))

    def test_bad_input(self) -> None:
        for body in (b"{", b"[]", b"{}", b'{"name": 1}'):
            self.assertEqual(self.call("POST", "/", body)[0], 400, body)
        self.assertEqual(self.call("POST", "/cart/items", {"sku": "a", "quantity": 0})[0], 400)
        self.assertEqual(self.call("POST", "/nope", {})[0], 404)
        self.assertEqual(self.call("POST", "/", b"x" * (app.MAX_BODY + 1))[0], 413)

    def test_cart_is_kept_per_session(self) -> None:
        self.call("POST", "/cart/items", {"sku": "book"}, X_Session_Id="s1")
        _, cart = self.call("GET", "/cart", X_Session_Id="s1")
        self.assertEqual(cart, {"items": [{"sku": "book", "quantity": 1}]})
        self.assertEqual(self.call("GET", "/cart", X_Session_Id="s2")[1], {"items": []})

    def test_planted_bug_cart_is_not_shared_between_copies(self) -> None:
        other = self.start()
        self.call("POST", "/cart/items", {"sku": "book"}, X_Session_Id="s1")
        self.assertEqual(self.call("GET", "/cart", server=other, X_Session_Id="s1")[1], {"items": []})


if __name__ == "__main__":
    unittest.main()
