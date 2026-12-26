"""Sample service "alerts": receives the mesh's notify hook.

POST /payment-unknown is called when no check could settle a payment. The mesh
may repeat a notification, so alerts with the same key are kept once.
"""

from __future__ import annotations

import json
import os
import signal
import sys
import threading
from collections import OrderedDict
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import urlsplit

MAX_BODY = 64 * 1024
MAX_ALERTS = 1000


class Handler(BaseHTTPRequestHandler):
    """Routes requests. The server attribute holds the alerts."""

    server: Server
    protocol_version = "HTTP/1.1"
    timeout = 5  # closes idle connections, so that shutdown can finish
    wbufsize = -1  # sends head and body in one segment
    disable_nagle_algorithm = True

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        if path == "/health":
            self._reply(HTTPStatus.OK, {"status": "ok"})
        elif path == "/":
            self._reply(HTTPStatus.OK, {"alerts": self.server.alerts()})
        else:
            self._reply(HTTPStatus.NOT_FOUND, {"error": "not found"})

    def do_POST(self) -> None:
        length = self.headers.get("Content-Length", "")
        if not length.isdecimal() or int(length) > MAX_BODY:
            self.close_connection = True  # the body stays unread
            self._reply(HTTPStatus.BAD_REQUEST, {"error": f"Content-Length up to {MAX_BODY} is required"})
            return
        raw = self.rfile.read(int(length))
        if urlsplit(self.path).path != "/payment-unknown":
            self._reply(HTTPStatus.NOT_FOUND, {"error": "not found"})
            return
        try:
            alert = json.loads(raw)
        except ValueError:
            alert = None
        if not isinstance(alert, dict) or not isinstance(alert.get("key"), str):
            self._reply(HTTPStatus.BAD_REQUEST, {"error": "body must be a JSON object with a key"})
            return
        self.server.add(alert)
        # The key identifies a payment, so it stays out of the log.
        log("ALERT: payment outcome unknown", target=alert.get("service"), reason=alert.get("reason"))
        self._reply(HTTPStatus.ACCEPTED, {"status": "accepted"})

    def _reply(self, status: HTTPStatus, value: Any) -> None:
        payload = json.dumps(value).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: Any) -> None:
        """Only alerts are logged."""


class Server(ThreadingHTTPServer):
    """An HTTP server that keeps the latest alerts in memory."""

    daemon_threads = False
    request_queue_size = 128

    def __init__(self, address: tuple[str, int]) -> None:
        super().__init__(address, Handler)
        self._lock = threading.Lock()
        self._alerts: OrderedDict[tuple[Any, ...], dict[str, Any]] = OrderedDict()

    def add(self, alert: dict[str, Any]) -> None:
        identity = tuple(str(alert.get(name)) for name in ("service", "method", "path", "key"))
        with self._lock:
            self._alerts[identity] = alert
            if len(self._alerts) > MAX_ALERTS:
                self._alerts.popitem(last=False)

    def alerts(self) -> list[dict[str, Any]]:
        with self._lock:
            return list(self._alerts.values())


def log(message: str, **fields: Any) -> None:
    print(json.dumps({"service": "alerts", "msg": message, **fields}), file=sys.stderr, flush=True)


def main() -> None:
    server = Server((os.environ.get("HOST", "0.0.0.0"), int(os.environ.get("PORT", "9004"))))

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
