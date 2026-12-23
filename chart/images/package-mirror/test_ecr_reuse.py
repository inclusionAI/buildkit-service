"""Offline contract tests for the read-only ECR Public mirror."""

import hashlib
import http.client
import http.server
import runpy
import tempfile
import threading
import unittest
from pathlib import Path

mod = runpy.run_path(str(Path(__file__).parents[2] / "files/ecr-reuse.py"))
body = b'{"schemaVersion":2}'
sha = "sha256:" + hashlib.sha256(body).hexdigest()
base = "/v2/docker/library/ubuntu/"
tag = base + "manifests/24.04"


class Hub(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.calls.append((self.command, self.path, self.headers))
        data = self.server.data
        if self.headers.get("Range"):
            self.send_response(206)
            self.send_header("Content-Range", f"bytes 2-{len(data) - 1}/{len(data)}")
            data = data[2:]
        else:
            self.send_response(self.server.status)
        self.send_header("Content-Type", "application/vnd.oci.image.index.v1+json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Docker-Content-Digest", self.server.digest)
        self.end_headers()
        if self.command == "GET":
            self.wfile.write(data)

    do_HEAD = do_GET


class TestReuse(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "rules.json"
        self.path.write_text('["ubuntu"]')
        self.hub = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Hub)
        self.hub.calls = []
        self.hub.data = body
        self.hub.digest = sha
        self.hub.status = 200
        self.edge = mod["Mirror"](
            ("127.0.0.1", 0), f"127.0.0.1:{self.hub.server_port}", self.path
        )
        for server in (self.hub, self.edge):
            self.addCleanup(server.server_close)
            threading.Thread(
                target=server.serve_forever, args=(0.01,), daemon=True
            ).start()
            self.addCleanup(server.shutdown)

    def request(self, path, code=200, method="GET", headers=None):
        c = http.client.HTTPConnection("127.0.0.1", self.edge.server_port, timeout=3)
        try:
            c.request(method, path, headers=headers or {})
            with c.getresponse() as r:
                self.assertEqual(r.status, code)
                return r.headers, r.read(1024)
        finally:
            c.close()

    def test_tag_alias_raw_index_no_credential_forwarding(self):
        headers, data = self.request(
            tag + "?ns=public.ecr.aws",
            method="HEAD",
            headers={"Authorization": "private", "Cookie": "private"},
        )
        self.assertEqual(headers["Docker-Content-Digest"], sha)
        self.assertEqual(data, b"")
        method, path, h = self.hub.calls[0]
        self.assertEqual((method, path), ("GET", "/v2/library/ubuntu/manifests/24.04"))
        self.assertNotIn("Authorization", h)
        self.assertNotIn("Cookie", h)
        self.assertEqual(self.request(tag)[1], body)

    def test_hot_reload_and_digest(self):
        self.request(tag.replace("24.04", "latest"))
        self.request(base + "manifests/" + sha)
        self.assertEqual(self.hub.calls[-1][1], "/v2/library/ubuntu/manifests/" + sha)
        self.request(base + "manifests/sha256:" + "1" * 64, 502)
        self.path.write_text("[]")
        self.request(tag, 404)
        self.request(base + "manifests/" + sha, 404)
        self.path.write_text("{")
        self.request(tag, 404)
        self.path.write_text('["ubuntu"]')
        self.request(tag)
        self.hub.digest = ""
        self.request(tag, 502)

    def test_scope(self):
        for path in [
            tag + "?ns=evil",
            tag.replace("ubuntu", "python"),
            "/v2/example/sample-base/manifests/latest",
            tag.replace("ubuntu", "ubuntu-evil"),
            tag.replace("docker/library", "other"),
            base + "blobs/latest",
            base + "manifests/../foo",
        ]:
            self.request(path, 404)
        self.request(tag, 501, method="PUT")
        self.assertEqual(self.hub.calls, [])

    def test_mismatch_redirect_and_miss(self):
        self.hub.data = b"tampered"
        self.request(tag, 502)
        self.hub.status = 307
        self.request(tag, 502)
        self.hub.status = 404
        self.request(tag, 404)

    def test_blob_range(self):
        url = base + "blobs/" + sha
        self.request(url, method="HEAD")
        h, data = self.request(url, 206, headers={"Range": "bytes=2-"})
        self.assertEqual(data, body[2:])
        self.assertTrue(h["Content-Range"].startswith("bytes 2-"))
        self.request(url, 416, headers={"Range": "bytes=1-2,4-5"})

    def test_ecr_replica_uses_only_original_digests(self):
        acr = self.path.with_name("acr.json")
        acr.write_text('{"example/sample-base":"replicas/sample-base"}')
        self.edge.policy.legacy = acr
        self.edge.acr = self.edge.hub
        self.edge.hub = "127.0.0.1:0"
        root = "/v2/example/sample-base/"
        for ref in ("latest", "other", "sha256:bad"):
            self.request(root + "manifests/" + ref, 404, method="HEAD")
        for prefix in (
            "another/sample-base",
            "example/sample-base-dev",
            "example/../sample-base",
        ):
            self.request("/v2/" + prefix + "/manifests/" + sha, 404)
        self.request(root + "manifests/" + sha + "?ns=evil", 404)
        self.assertEqual(self.hub.calls, [])
        for kind in ("manifests", "blobs"):
            path = root + kind + "/" + sha
            self.assertEqual(
                self.request(
                    path + "?ns=public.ecr.aws", headers={"Authorization": "private"}
                )[1],
                body,
            )
            self.assertEqual(
                self.hub.calls[-1][1], "/v2/replicas/sample-base/" + kind + "/" + sha
            )
            self.assertNotIn("Authorization", self.hub.calls[-1][2])
        self.hub.status = 404
        self.request(root + "manifests/" + sha, 404)
        self.hub.status = 200
        self.hub.data = b"other"
        self.request(root + "manifests/" + sha, 502)
        acr.write_text("{}")
        self.request(root + "manifests/" + sha, 404)
        acr.write_text('{"example/sample-base":"../secret"}')
        self.request(root + "manifests/" + sha, 404)

    def test_pins_and_policy_reload(self):
        import json

        self.edge.acr = self.edge.hub
        self.edge.hub = "127.0.0.1:0"
        key = "public.ecr.aws/example/sample-base"
        path = "/v2/example/sample-base/manifests/"
        target = "acr/team/sample-base"
        rule = {"target": target, "digest": sha}
        rules = {key: {"target": target}, key + ":latest": rule}
        self.path.write_text("{")
        self.request("/v2/", 503)
        self.path.write_text(json.dumps(rules))
        self.request("/v2/")
        self.request(path + "latest?ns=public.ecr.aws", method="HEAD")
        self.assertEqual(
            self.hub.calls[-1][1], "/v2/team/sample-base/manifests/" + sha
        )
        self.request(path + "other", 404)
        self.request(path + "sha256:" + "1" * 64, 502)
        self.assertTrue(self.hub.calls[-1][1].endswith("1" * 64))
        self.hub.data = b"corrupt"
        self.request(path + "latest", 502)
        self.hub.data = body
        for bad in (
            "{",
            '{"x":1,"x":2}',
            json.dumps({key + ":latest": {"target": "https://evil", "digest": sha}}),
            json.dumps({key + ":latest": dict(rule, digest="sha256:bad")}),
            json.dumps({key + ":latest": rule, key: {"target": "acr/other/repo"}}),
            json.dumps({key + ":latest": rule, key + ":v2": {"target": target}}),
        ):
            self.path.write_text(bad)
            self.request(path + "latest")
        self.path.write_text(json.dumps({key + ":latest": rule}))
        self.request(path + "latest")
        self.request(path + sha)
        self.request(path.replace("manifests", "blobs") + sha)
        self.path.write_text(json.dumps({key: {"target": target}}))
        self.request(path + "latest", 404)
        self.request(path + sha)
        self.path.write_text("{}")
        self.request(path + sha, 404)
        self.request(path + "latest", 404)
