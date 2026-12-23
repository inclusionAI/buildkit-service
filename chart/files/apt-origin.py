"""Loopback-only origin transport for apt-cacher-ng. No cache or client-selected targets."""

import datetime
import http.client
import http.server
import json
import os
import random
import re
import socket
import threading
import time
import urllib.parse

PORT = 18081
MAX_RELEASE = 1024 * 1024
RETRY_STATUS = {500, 502, 503, 504}
RESPONSE_HEADERS = (
    "Content-Type",
    "Last-Modified",
    "ETag",
    "Accept-Ranges",
    "Content-Range",
    "Cache-Control",
    "Expires",
    "Retry-After",
    "Content-Encoding",
)
PATH = re.compile(r"/(debian|ubuntu|ubusec)/([a-zA-Z0-9.+~_:@%/-]+)")
TRANSIENT = (OSError, http.client.HTTPException)


def origins(primary, fallback):
    result = {}
    for key in ("debian", "ubuntu", "ubusec"):
        urls = (
            primary.rstrip("/") + "/" + ("ubuntu" if key == "ubusec" else key),
            fallback[key],
        )
        pair = []
        for index, url in enumerate(urls):
            u = urllib.parse.urlsplit(url)
            if (
                not u.hostname
                or u.username is not None
                or u.query
                or u.fragment
                or u.scheme not in ("http", "https")
                or (index and u.scheme != "https")
                or u.hostname in ("localhost", "127.0.0.1", "::1")
            ):
                raise ValueError("invalid APT origin")
            pair.append(u)
        if pair[0].hostname == pair[1].hostname:
            raise ValueError("use distinct APT origins")
        result[key] = pair
    return result


def interrupt(sock):
    try:
        sock.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass


class Server(http.server.ThreadingHTTPServer):
    request_queue_size = 128

    def __init__(self, routes, port=PORT, timeout=6, limit=128):
        self.routes = routes
        self.timeout_per_try = timeout
        self.slots = threading.BoundedSemaphore(limit)
        super().__init__(("127.0.0.1", port), Handler)

    def process_request(self, request, address):
        if not self.slots.acquire(False):
            try:
                request.settimeout(0.25)
                request.sendall(
                    b"HTTP/1.1 503 Busy\r\nConnection: close\r\nContent-Length: 0\r\n\r\n"
                )
            except OSError:
                pass
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, address)
        except Exception:
            self.slots.release()
            raise

    def process_request_thread(self, request, address):
        try:
            super().process_request_thread(request, address)
        finally:
            self.slots.release()


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    timeout = 12

    def log_message(self, *args):
        pass

    def reject(self, status):
        self.close_connection = True
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.send_header("Connection", "close")
        self.end_headers()

    def do_GET(self):
        match = PATH.fullmatch(self.path)
        if (
            not match
            or ".." in urllib.parse.unquote(self.path).split("/")
            or "Authorization" in self.headers
            or "Proxy-Authorization" in self.headers
            or "Cookie" in self.headers
            or "Transfer-Encoding" in self.headers
            or self.headers.get("Content-Length", "0") != "0"
        ):
            self.reject(400)
            return
        repo, path = match.groups()
        primary, backup = self.server.routes[repo]
        release = path.rsplit("/", 1)[-1] in {"InRelease", "Release", "Release.gpg"}
        # Do not splice a partial file or conditional response across origins.
        ranged = "Range" in self.headers or "If-Range" in self.headers
        targets = (primary, primary) if ranged else (primary, primary, backup)
        self.sent = False
        for i, origin in enumerate(targets):
            if i:
                time.sleep(random.uniform(0.04, 0.18))
            started = time.monotonic()
            self.phase = "upstream_connect"
            self.status = self.expected_bytes = self.headers_ms = None
            self.written_bytes = 0
            try:
                code = self.fetch(origin, path, release, i == 2, started)
            except TRANSIENT as exc:
                code = type(exc).__name__
            if i or not self.sent or not isinstance(code, int) or code >= 500:
                event = dict(repo=repo, attempt=i + 1, result=code, sent=self.sent)
                if not isinstance(code, int) or code >= 500:
                    # Only validated paths reach here. Never log client headers.
                    event.update(
                        timestamp=datetime.datetime.now(datetime.timezone.utc).isoformat(),
                        method=self.command,
                        path=self.path[:512],
                        ranged=ranged,
                        origin="backup" if i == 2 else "primary",
                        phase=self.phase,
                        upstream_status=self.status,
                        upstream_headers_ms=self.headers_ms,
                        elapsed_ms=round((time.monotonic() - started) * 1000, 2),
                        expected_bytes=self.expected_bytes,
                        written_bytes=self.written_bytes,
                    )
                print(json.dumps(event), flush=True)
            if self.sent:
                if not isinstance(code, int):
                    self.close_connection = True
                return
        self.reject(code if isinstance(code, int) and code in RETRY_STATUS else 502)

    do_HEAD = do_GET

    def fetch(self, origin, path, release, backup, started):
        headers = {
            "Accept-Encoding": "identity",
            "Connection": "close",
            "User-Agent": "BuildKit-Package-Mirror/1.0",
        }
        if not backup:
            for key in ("Range", "If-Range", "If-Modified-Since", "If-None-Match"):
                if key in self.headers:
                    headers[key] = self.headers[key]
        cls = (
            http.client.HTTPSConnection
            if origin.scheme == "https"
            else http.client.HTTPConnection
        )
        seconds = self.server.timeout_per_try
        start = time.monotonic()
        conn = cls(origin.hostname, origin.port, timeout=min(seconds, 3))
        timer = None
        try:
            conn.connect()
            remaining = seconds - (time.monotonic() - start)
            if remaining <= 0:
                raise TimeoutError("connect timeout")
            sock = conn.sock
            sock.settimeout(remaining)
            timer = threading.Timer(remaining, interrupt, (sock,))
            timer.daemon = True
            timer.start()
            self.phase = "upstream_request"
            conn.request(
                self.command, origin.path.rstrip("/") + "/" + path, headers=headers
            )
            self.phase = "upstream_headers"
            with conn.getresponse() as response:
                status = self.status = response.status
                self.headers_ms = round((time.monotonic() - started) * 1000, 2)
                if status in RETRY_STATUS and not response.getheader("Retry-After"):
                    return status
                # Never let a redirect bypass the configured origins.
                if status in (301, 302, 303, 307, 308):
                    return 502
                if status >= 400:
                    # An explicit permanent error or Retry-After is final. Never
                    # retry just because its diagnostic body was truncated.
                    self.expected_bytes = 0
                    self.phase = "downstream_headers"
                    self.sent = True
                    self.send_response(status)
                    if response.getheader("Retry-After"):
                        self.send_header(
                            "Retry-After", response.getheader("Retry-After")
                        )
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return status
                empty = self.command == "HEAD" or status in (204, 304)
                length = response.length
                self.expected_bytes = 0 if empty else length
                self.phase = "upstream_body"
                payload = None
                if not empty and release and status in (200, 206):
                    if length is not None and length > MAX_RELEASE:
                        return 502
                    payload = response.read(MAX_RELEASE + 1)
                    if (
                        not payload
                        or len(payload) > MAX_RELEASE
                        or (length is not None and len(payload) != length)
                    ):
                        return 502
                    length = self.expected_bytes = len(payload)
                elif not empty:
                    # Wait for the first byte before committing headers.
                    payload = response.read1(65536)
                    if not payload and (length or status in (200, 206)):
                        return 502
                timer.cancel()
                if not empty and not response.isclosed():
                    sock.settimeout(20)  # streamed payload idle budget
                self.phase = "downstream_headers"
                self.sent = True
                self.send_response(status)
                for key in RESPONSE_HEADERS:
                    value = response.getheader(key)
                    if value is not None:
                        self.send_header(key, value)
                if length is not None and not empty:
                    self.send_header("Content-Length", str(length))
                elif (
                    self.command == "HEAD"
                    and response.getheader("Content-Length") is not None
                ):
                    self.send_header(
                        "Content-Length", response.getheader("Content-Length")
                    )
                elif not empty:
                    self.close_connection = True
                    self.send_header("Connection", "close")
                self.end_headers()
                if not empty:
                    while payload:
                        self.phase = "downstream_body"
                        self.wfile.write(payload)
                        # A failed sendall may have written part of its last chunk.
                        self.written_bytes += len(payload)
                        self.phase = "upstream_body"
                        payload = response.read1(65536)
                    if length is not None and self.written_bytes != length:
                        raise http.client.IncompleteRead(b"")
                return status
        finally:
            if timer:
                timer.cancel()
            conn.close()


if __name__ == "__main__":
    routes = origins(os.environ["APT_PRIMARY"], json.loads(os.environ["APT_BACKUPS"]))
    Server(routes).serve_forever()
