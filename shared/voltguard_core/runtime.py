"""Shared container lifecycle helpers (/healthz HTTP probe, signals, JSON logging)."""

from __future__ import annotations

import json
import logging
import signal
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable


def configure_json_logging(service_name: str, level: int = logging.INFO) -> logging.Logger:
    """Configure structured stdout logging for Condense CTF and local runs."""
    logging.basicConfig(
        level=level,
        format=f"%(asctime)s | {service_name} | %(levelname)s | %(message)s",
    )
    return logging.getLogger(service_name)


def start_healthz_server(port: int, status_fn: Callable[[], dict]) -> ThreadingHTTPServer:
    """Start a daemon HTTP server exposing /healthz and /readyz for Condense probes."""

    class _Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path not in ("/healthz", "/readyz"):
                self.send_response(404)
                self.end_headers()
                return
            body = json.dumps(status_fn()).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args: object) -> None:  # noqa: A002
            return

    server = ThreadingHTTPServer(("0.0.0.0", port), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name=f"healthz-{port}")
    thread.start()
    return server


def install_shutdown_event() -> threading.Event:
    """Install SIGINT/SIGTERM handlers that set a shared shutdown threading.Event."""
    stop_event = threading.Event()

    def _handle(signum: int, _frame: object) -> None:
        logging.getLogger(__name__).info("Received signal %s; draining stream...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _handle)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _handle)
    return stop_event
