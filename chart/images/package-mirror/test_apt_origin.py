"""Loopback-only tests of retry boundaries. No APT or public network required."""

import http.client
import http.server
import io
import json
import runpy
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import urlsplit

MODULE = runpy.run_path(str(Path(__file__).parents[2] / "files/apt-origin.py"))


class Origin(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        scenario = self.server.actions.pop(0)
        self.server.calls.append((self.path, dict(self.headers)))
        if scenario == "close":
            return
        self.send_response(scenario if isinstance(scenario, int) else 200)
        if scenario == 503:
            self.send_header("Retry-After", "60")
        self.send_header("Content-Length", "8")
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(b"data" if scenario == "partial" else b"complete")

    do_HEAD = do_GET


class TestOrigin(unittest.TestCase):
    def setUp(self):
        self.source = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Origin)
        self.source.calls = []
        url = f"http://127.0.0.1:{self.source.server_port}/"
        routes = {"debian": [urlsplit(url + "primary"), urlsplit(url + "backup")]}
        self.guard = MODULE["Server"](routes, port=0, timeout=2)
        for server in (self.source, self.guard):
            self.addCleanup(server.server_close)
            threading.Thread(
                target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True
            ).start()
            self.addCleanup(server.shutdown)

    def request(self, actions, headers=None, method="GET", path="/debian/InRelease"):
        self.source.actions = list(actions)
        connection = http.client.HTTPConnection(
            "127.0.0.1", self.guard.server_port, timeout=5
        )
        try:
            connection.request(method, path, headers=headers or {})
            result = connection.getresponse()
            self.assertEqual(result.status, actions[-1])
            self.assertEqual(self.source.actions, [])
            return result
        finally:
            self.addCleanup(connection.close)

    def test_fallback(self):
        with self.request(["close", "partial", 200], {"If-None-Match": "old"}) as r:
            self.assertEqual(r.read(16), b"complete")
        self.assertEqual(
            [path for path, _ in self.source.calls],
            ["/primary/InRelease"] * 2 + ["/backup/InRelease"],
        )
        self.assertNotIn("If-None-Match", self.source.calls[-1][1])

    def test_no_retry(self):
        for status in (403, 404, 429, 503):
            with self.request([status]) as r:
                if status == 503:
                    self.assertEqual(r.getheader("Retry-After"), "60")

    def test_head(self):
        with self.request([502, 200], method="HEAD") as r:
            self.assertEqual(r.getheader("Content-Length"), "8")
            self.assertEqual(r.read(1), b"")

    def test_range(self):
        with self.request([502, 502], {"Range": "bytes=10-"}):
            pass
        self.assertEqual([p for p, _ in self.source.calls], ["/primary/InRelease"] * 2)

    def test_stream_does_not_splice(self):
        self.source.actions = ["partial", 200]
        c = http.client.HTTPConnection("127.0.0.1", self.guard.server_port, timeout=5)
        self.addCleanup(c.close)
        c.request("GET", "/debian/pool/x.deb")
        with c.getresponse() as r:
            self.assertEqual(r.read(16), b"data")
            self.assertEqual(r.read(16), b"")
        self.assertEqual(self.source.actions, [200])

    def logged_request(self, actions, fail_write=None):
        self.source.actions = list(actions)
        client = Mock()
        client.makefile.return_value = io.BytesIO(
            b"GET /debian/pool/x.deb HTTP/1.1\r\nConnection: close\r\n"
            b"If-None-Match: private-value\r\n\r\n"
        )
        if fail_write:
            client.sendall.side_effect = [None] * (fail_write - 1) + [BrokenPipeError()]
        with redirect_stdout(io.StringIO()) as output:
            MODULE["Handler"](client, ("127.0.0.1", 1234), self.guard)
        self.assertNotIn("private-value", output.getvalue())
        return [json.loads(line) for line in output.getvalue().splitlines()]

    def test_downstream_disconnect(self):
        for write, phase in enumerate(("downstream_headers", "downstream_body"), 1):
            with self.subTest(phase=phase):
                event, = self.logged_request([200, 502], fail_write=write)
                self.assertEqual(self.source.actions, [502])
                self.assertEqual(event["phase"], phase)
                self.assertEqual(event["result"], "BrokenPipeError")
                self.assertTrue(event["sent"])
                self.assertEqual(event["path"], "/debian/pool/x.deb")
                self.assertEqual(event["upstream_status"], 200)
                self.assertEqual(event["expected_bytes"], 8)
                self.assertEqual(event["written_bytes"], 0)
                self.assertTrue(event["timestamp"].endswith("+00:00"))
                self.assertGreaterEqual(event["elapsed_ms"], event["upstream_headers_ms"])

    def test_partial_origin_and_retry_reset(self):
        event, = self.logged_request(["partial"])
        self.assertEqual(event["result"], "IncompleteRead")
        self.assertEqual(event["phase"], "upstream_body")
        self.assertEqual(event["written_bytes"], 4)
        self.assertEqual(event["expected_bytes"], 8)
        first, second, last = self.logged_request([502, "close", 200])
        self.assertEqual(first["upstream_status"], 502)
        self.assertIsNone(second["upstream_status"])
        self.assertIsNone(second["upstream_headers_ms"])
        self.assertEqual(last["result"], 200)
        self.assertEqual(self.logged_request([200]), [])

    def test_invalid_backup(self):
        with self.assertRaises(ValueError):
            MODULE["origins"]("http://a.invalid", {"debian": "http://b.invalid/debian"})
