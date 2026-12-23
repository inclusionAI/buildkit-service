#!/usr/bin/env python3
import hashlib
import http.client
import os
import re
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit


PORT = int(os.environ.get("GIT_ROUTER_PORT", "8080"))
HEALTH_PORT = int(os.environ.get("GIT_ROUTER_HEALTH_PORT", "8081"))
TIMEOUT_SECONDS = int(os.environ.get("GIT_ROUTER_TIMEOUT_SECONDS", "7200"))
MAX_HANDLER_THREADS = int(os.environ.get("GIT_ROUTER_MAX_HANDLER_THREADS", "512"))
SHARDS = tuple(
    shard.strip()
    for shard in os.environ.get("GIT_ROUTER_SHARDS", "").split(",")
    if shard.strip()
)
REPO_RE = re.compile(r"^/(?:cache/|fresh/)?([^/]+)/(.+?\.git)(?:/.*)?$")
HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
}


class ClientDisconnected(Exception):
    """The downstream client closed; retrying another shard would amplify work."""


def repository_key(path):
    match = REPO_RE.match(urlsplit(path).path)
    if match is None:
        return None
    host, repo = match.groups()
    return f"{host.lower()}/{repo}"


def ordered_shards(key, shards=SHARDS):
    return sorted(
        shards,
        key=lambda shard: hashlib.sha256(f"{key}\0{shard}".encode()).digest(),
        reverse=True,
    )


def split_shard(shard):
    host, separator, port = shard.rpartition(":")
    if not separator:
        return shard, 8080
    return host, int(port)


class Metrics:
    def __init__(self):
        self.lock = threading.Lock()
        self.responses = {}
        self.fallbacks = 0
        self.backend_errors = 0

    def response(self, status):
        with self.lock:
            self.responses[status] = self.responses.get(status, 0) + 1

    def fallback(self):
        with self.lock:
            self.fallbacks += 1

    def backend_error(self):
        with self.lock:
            self.backend_errors += 1

    def render(self):
        with self.lock:
            responses = dict(self.responses)
            fallbacks = self.fallbacks
            backend_errors = self.backend_errors
        lines = [
            "# HELP git_router_requests_total Git router responses by status code.",
            "# TYPE git_router_requests_total counter",
        ]
        for status in sorted(responses):
            lines.append(f'git_router_requests_total{{code="{status}"}} {responses[status]}')
        lines.extend(
            [
                "# HELP git_router_fallbacks_total Requests sent to a secondary shard after a connection failure.",
                "# TYPE git_router_fallbacks_total counter",
                f"git_router_fallbacks_total {fallbacks}",
                "# HELP git_router_backend_errors_total Requests for which every shard connection failed.",
                "# TYPE git_router_backend_errors_total counter",
                f"git_router_backend_errors_total {backend_errors}",
            ]
        )
        return "\n".join(lines) + "\n"


METRICS = Metrics()


class RouterServer(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 1024

    def __init__(self, server_address, handler_class):
        super().__init__(server_address, handler_class)
        self._handler_slots = (
            threading.BoundedSemaphore(MAX_HANDLER_THREADS)
            if MAX_HANDLER_THREADS > 0
            else None
        )

    def process_request(self, request, client_address):
        if self._handler_slots is not None:
            self._handler_slots.acquire()
        try:
            super().process_request(request, client_address)
        except BaseException:
            if self._handler_slots is not None:
                self._handler_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            if self._handler_slots is not None:
                self._handler_slots.release()


class Handler(BaseHTTPRequestHandler):
    server_version = "git-cache-router/1.0"

    def do_GET(self):
        self.handle_request()

    def do_POST(self):
        self.handle_request()

    def handle_request(self):
        path = urlsplit(self.path).path
        if path == "/healthz":
            self.respond_text(200, "ok\n", record_metric=False)
            return
        if path == "/metrics":
            self.respond_text(
                200,
                METRICS.render(),
                "text/plain; version=0.0.4",
                record_metric=False,
            )
            return
        key = repository_key(self.path)
        if key is None:
            self.respond_text(404, "expected /<host>/<owner>/<repo>.git/...\n")
            return
        if not SHARDS:
            METRICS.backend_error()
            self.respond_text(503, "git router has no configured shards\n")
            return

        content_length = int(self.headers.get("Content-Length", "0") or "0")
        body = self.rfile.read(content_length) if content_length else b""
        failures = []
        for index, shard in enumerate(ordered_shards(key)):
            try:
                self.proxy(shard, body)
                if index:
                    METRICS.fallback()
                return
            except ClientDisconnected:
                self.close_connection = True
                return
            except (ConnectionError, OSError, TimeoutError, http.client.HTTPException) as exc:
                failures.append(f"{shard}: {type(exc).__name__}")

        METRICS.backend_error()
        detail = "; ".join(failures)
        self.log_error("all shards unavailable for %s: %s", key, detail)
        self.respond_text(502, "all git cache shards unavailable: " + detail + "\n")

    def proxy(self, shard, body):
        host, port = split_shard(shard)
        connection = http.client.HTTPConnection(host, port, timeout=TIMEOUT_SECONDS)
        headers = {
            key: value
            for key, value in self.headers.items()
            if key.lower() not in HOP_HEADERS | {"host", "content-length"}
        }
        if body:
            headers["Content-Length"] = str(len(body))
        headers["Host"] = host
        headers["X-Git-Cache-Shard"] = shard
        try:
            connection.request(self.command, self.path, body=body or None, headers=headers)
            response = connection.getresponse()
            try:
                self.send_response(response.status, response.reason)
                for key, value in response.getheaders():
                    if key.lower() not in HOP_HEADERS:
                        self.send_header(key, value)
                self.end_headers()
            except (BrokenPipeError, ConnectionResetError) as exc:
                self.close_connection = True
                raise ClientDisconnected from exc
            METRICS.response(response.status)
            while True:
                try:
                    chunk = response.read(64 * 1024)
                except (ConnectionError, OSError, TimeoutError, http.client.HTTPException) as exc:
                    # Headers have already reached the client, so retrying another
                    # shard would produce a corrupt double response. Close this
                    # client connection and let Git retry the operation instead.
                    METRICS.backend_error()
                    self.close_connection = True
                    self.log_error("backend stream from %s failed: %s", shard, exc)
                    return
                if not chunk:
                    break
                try:
                    self.wfile.write(chunk)
                except (BrokenPipeError, ConnectionResetError):
                    self.close_connection = True
                    break
        finally:
            connection.close()

    def respond_text(
        self,
        status,
        body,
        content_type="text/plain; charset=utf-8",
        record_metric=True,
    ):
        data = body.encode()
        try:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
            return
        if record_metric:
            METRICS.response(status)
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True

    def log_message(self, fmt, *args):
        sys.stdout.write("%s - %s\n" % (self.address_string(), fmt % args))
        sys.stdout.flush()


class ControlHandler(BaseHTTPRequestHandler):
    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/healthz":
            self.respond_text(200, "ok\n")
        elif path == "/metrics":
            self.respond_text(200, METRICS.render(), "text/plain; version=0.0.4")
        else:
            self.respond_text(404, "not found\n")

    def respond_text(self, status, body, content_type="text/plain; charset=utf-8"):
        data = body.encode()
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        return


def main():
    if not SHARDS:
        raise SystemExit("GIT_ROUTER_SHARDS must contain at least one host:port")
    control_server = ThreadingHTTPServer(("", HEALTH_PORT), ControlHandler)
    control_server.daemon_threads = True
    control_thread = threading.Thread(
        target=control_server.serve_forever,
        name="git-router-control",
        daemon=True,
    )
    control_thread.start()
    server = RouterServer(("", PORT), Handler)
    server.serve_forever()


if __name__ == "__main__":
    main()
