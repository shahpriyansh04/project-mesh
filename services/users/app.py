"""Sample service "users": a user list, and a cart with a planted bug.

The cart lives in the memory of one process. With two copies, an item added
through one is missing from the other. The mesh's endpoint check must find this.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import unquote, urlsplit

MAX_BODY = 64 * 1024


class RequestError(Exception):
    """A problem with the client's request."""

    def __init__(self, status: HTTPStatus, message: str) -> None:
        super().__init__(message)
        self.status = status


class Store:
    """All state of this copy. Nothing is shared with other copies."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._users: dict[str, dict[str, str]] = {
            "1": {"id": "1", "name": "Ada"},
            "2": {"id": "2", "name": "Grace"},
            "3": {"id": "3", "name": "Linus"},
        }
        self._carts: dict[str, list[dict[str, Any]]] = {}

    def users(self) -> list[dict[str, str]]:
        with self._lock:
            return list(self._users.values())

    def user(self, user_id: str) -> dict[str, str] | None:
        with self._lock:
            return self._users.get(user_id)

    def add_user(self, name: str) -> dict[str, str]:
        with self._lock:
            user = {"id": str(len(self._users) + 1), "name": name}
            self._users[user["id"]] = user
            return user

    def cart(self, session: str) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._carts.get(session, []))

    def add_to_cart(self, session: str, sku: str, quantity: int) -> list[dict[str, Any]]:
        with self._lock:
            cart = self._carts.setdefault(session, [])
            cart.append({"sku": sku, "quantity": quantity})
            return list(cart)


class Handler(BaseHTTPRequestHandler):
    """Routes requests. The server attribute holds the store."""

    server: Server
    protocol_version = "HTTP/1.1"
    timeout = 5  # closes idle connections, so that shutdown can finish
    wbufsize = -1  # sends head and body in one segment
    disable_nagle_algorithm = True

    def do_GET(self) -> None:
        self._respond(self._get)

    do_HEAD = do_GET

    def do_POST(self) -> None:
        self._respond(self._post)

    def _get(self, path: str) -> tuple[HTTPStatus, Any]:
        store = self.server.store
        if path == "/health":
            return HTTPStatus.OK, {"status": "ok"}
        if path == "/":
            return HTTPStatus.OK, {"users": store.users()}
        if path == "/cart":
            return HTTPStatus.OK, {"items": store.cart(self._session())}
        user = store.user(path.removeprefix("/"))
        if user is None:
            raise RequestError(HTTPStatus.NOT_FOUND, "not found")
        return HTTPStatus.OK, user

    def _post(self, path: str) -> tuple[HTTPStatus, Any]:
        body = self._read_json()
        store = self.server.store
        if path == "/":
            return HTTPStatus.CREATED, store.add_user(text_field(body, "name"))
        if path == "/cart/items":
            quantity = body.get("quantity", 1)
            if not isinstance(quantity, int) or isinstance(quantity, bool) or quantity < 1:
                raise RequestError(HTTPStatus.BAD_REQUEST, "quantity must be a positive integer")
            items = store.add_to_cart(self._session(), text_field(body, "sku"), quantity)
            return HTTPStatus.CREATED, {"items": items}
        raise RequestError(HTTPStatus.NOT_FOUND, "not found")

    def _session(self) -> str:
        return self.headers.get("X-Session-Id", "default")

    def _read_json(self) -> dict[str, Any]:
        length = self.headers.get("Content-Length", "")
        if "Transfer-Encoding" in self.headers or not length.isdecimal():
            self.close_connection = True  # the body's end is unknown
            raise RequestError(HTTPStatus.LENGTH_REQUIRED, "Content-Length is required")
        if int(length) > MAX_BODY:
            self.close_connection = True
            raise RequestError(HTTPStatus.REQUEST_ENTITY_TOO_LARGE, "body is too large")
        try:
            body = json.loads(self.rfile.read(int(length)))
        except ValueError:
            raise RequestError(HTTPStatus.BAD_REQUEST, "body must be JSON") from None
        if not isinstance(body, dict):
            raise RequestError(HTTPStatus.BAD_REQUEST, "body must be a JSON object")
        return body

    def _respond(self, route: Any) -> None:
        start = time.monotonic()
        path = unquote(urlsplit(self.path).path)
        try:
            status, value = route(path)
        except RequestError as err:
            status, value = err.status, {"error": str(err)}
        payload = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(payload)
        if path != "/health":
            log("request", method=self.command, path=path, status=int(status),
                ms=round((time.monotonic() - start) * 1000, 1))

    def log_message(self, format: str, *args: Any) -> None:
        """Replaced by the structured log line in _respond."""


class Server(ThreadingHTTPServer):
    """An HTTP server that lets running requests finish when it closes."""

    daemon_threads = False
    request_queue_size = 128

    def __init__(self, address: tuple[str, int]) -> None:
        super().__init__(address, Handler)
        self.store = Store()


def text_field(body: dict[str, Any], name: str) -> str:
    value = body.get(name)
    if not isinstance(value, str) or not value:
        raise RequestError(HTTPStatus.BAD_REQUEST, f"{name} must be a non-empty string")
    return value


def log(message: str, **fields: Any) -> None:
    print(json.dumps({"service": "users", "msg": message, **fields}), file=sys.stderr, flush=True)


def main() -> None:
    server = Server((os.environ.get("HOST", "0.0.0.0"), int(os.environ.get("PORT", "9001"))))

    def stop(*_: Any) -> None:
        # shutdown blocks until serve_forever returns, which runs in this thread.
        threading.Thread(target=server.shutdown).start()

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    log("listening", port=server.server_port)
    server.serve_forever()
    server.server_close()
    log("stopped")


if __name__ == "__main__":
    main()
