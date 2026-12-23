"""Read-only ECR Public mirror. Official aliases and digest-only ACR replicas."""

import hashlib
import http.client
import http.server
import json
import os
import re
import threading
import signal

DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
NAME = re.compile(r"[a-z0-9]+(?:[._-][a-z0-9]+)*")
TAG = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")
SEG = r"[a-z0-9]+(?:[._-][a-z0-9]+)*"
SOURCE = re.compile(rf"public\.ecr\.aws/({SEG}(?:/{SEG})+)(?::({TAG.pattern}))?")
TARGET = re.compile(rf"acr/({SEG}/{SEG})")
ROUTE = re.compile(r"/v2/([^?]+)/(manifests|blobs)/([^/?]+)(?:\?ns=public\.ecr\.aws)?")
ACCEPT = ", ".join(
    (
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    )
)
LIMIT = 4 << 20


def read_policy(path):
    # Kubernetes swaps a projected directory atomically. Never mount via subPath.
    with open(path, "rb") as f:
        data = f.read(65537)
    if len(data) > 65536:
        raise ValueError("oversized policy")
    return data


def unique(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate mapping")
    return result


def parse(raw, legacy):
    rules = json.loads(raw, object_pairs_hook=unique)
    if isinstance(rules, list):
        # During a rolling upgrade old pods still consume the two legacy files.
        if not all(isinstance(r, str) and NAME.fullmatch(r) for r in rules):
            raise ValueError("invalid official image")
        rules = {
            f"public.ecr.aws/docker/library/{r}": {"target": f"docker.io/library/{r}"}
            for r in rules
        }
        replicas = json.loads(legacy, object_pairs_hook=unique)
        if not isinstance(replicas, dict):
            raise ValueError("invalid replicas")
        for repo, target in replicas.items():
            if not TARGET.fullmatch("acr/" + repo) or not isinstance(target, str):
                raise ValueError("invalid replica")
            rules["public.ecr.aws/" + repo] = {"target": "acr/" + target}
    if not isinstance(rules, dict):
        raise ValueError("expected imageMappings")
    repos, pins = {}, {}
    for source, rule in rules.items():
        m = SOURCE.fullmatch(source)
        if not m or not isinstance(rule, dict):
            raise ValueError("invalid source")
        repo, tag = m.groups()
        dest = rule.get("target", "")
        if (
            not tag
            and re.fullmatch(r"docker/library/" + SEG, repo)
            and dest == "docker.io/" + repo.removeprefix("docker/")
        ):
            backend = ("hub", dest.removeprefix("docker.io/"))
        else:
            target = TARGET.fullmatch(dest)
            if not target:
                raise ValueError("untrusted destination")
            backend = ("acr", target[1])
        # A blob request has no tag, so every tag must share the same backend.
        if repos.setdefault(repo, backend) != backend:
            raise ValueError("conflicting repository targets")
        if tag:
            if set(rule) != {"target", "digest"} or not DIGEST.fullmatch(
                rule["digest"]
            ):
                raise ValueError("invalid pin")
            pins[repo, tag] = rule["digest"]
        elif set(rule) != {"target"}:
            raise ValueError("unexpected mapping field")
    return repos, pins


class Policy:
    def __init__(self, path, legacy=None):
        self.path, self.legacy = path, legacy
        self.lock = threading.Lock()
        self.snapshot = self.previous = None

    def current(self):
        with self.lock:
            try:
                raw = read_policy(self.path)
                legacy = (
                    read_policy(self.legacy)
                    if self.legacy and raw.lstrip().startswith(b"[")
                    else b"{}"
                )
                if self.previous != (raw, legacy):
                    self.snapshot = parse(raw, legacy)
                    self.previous = raw, legacy
                    print(
                        json.dumps(
                            dict(event="policy_loaded", pins=len(self.snapshot[1]))
                        ),
                        flush=True,
                    )
            except (OSError, ValueError, TypeError, RecursionError):
                print(
                    json.dumps(
                        dict(event="invalid_policy", retained=self.snapshot is not None)
                    ),
                    flush=True,
                )
            return self.snapshot


def resolve(path, policy):
    match = ROUTE.fullmatch(path)
    if not match:
        return None
    repo, kind, ref = match.groups()
    repos, pins = policy
    if repo not in repos:
        return None
    backend, target = repos[repo]
    if DIGEST.fullmatch(ref):
        return backend, target, kind, ref
    if kind != "manifests" or not TAG.fullmatch(ref):
        return None
    if backend == "hub":
        return backend, target, kind, ref
    if (repo, ref) in pins:
        return backend, target, kind, pins[repo, ref]
    return None


class Mirror(http.server.ThreadingHTTPServer):
    daemon_threads = False
    request_queue_size = 128

    def __init__(self, address, hub, path, *, acr=None, acr_policy=None):
        self.acr = acr
        self.policy = Policy(path, acr_policy)
        self.hub = hub
        self.slots = threading.BoundedSemaphore(128)
        super().__init__(address, Handler)

    def process_request(self, request, address):
        if not self.slots.acquire(False):
            self.shutdown_request(request)
            return
        try:
            request.settimeout(30)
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
    # HTTP/1.0 close framing also prevents a failed stream being reused.
    def log_message(self, *args):
        pass

    def finish_empty(self, code):
        self.send_response(code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        self.started = False
        try:
            snapshot = self.server.policy.current()
            if snapshot is None:
                return self.finish_empty(503)
            if self.path == "/v2/":
                return self.finish_empty(200)
            route = resolve(self.path, snapshot)
            if not route:
                return self.finish_empty(404)
            backend, *route = route
            host = self.server.hub if backend == "hub" else self.server.acr
            if not host:
                return self.finish_empty(503)
            conn = http.client.HTTPConnection(host, timeout=30)
            try:
                self.forward(conn, *route)
            finally:
                conn.close()
        except (OSError, http.client.HTTPException, ValueError) as exc:
            print(
                json.dumps(dict(event="reuse_error", error=type(exc).__name__)),
                flush=True,
            )
            if not self.started:
                self.finish_empty(502)

    do_HEAD = do_GET

    def forward(self, conn, repo, kind, ref):
        # Do not forward user credentials, Host, ?ns, redirects or untrusted URLs.
        manifest = kind == "manifests"
        headers = {
            "Accept": ACCEPT if manifest else "*/*",
            "Accept-Encoding": "identity",
        }
        if not manifest and "Range" in self.headers:
            if not re.fullmatch(
                r"bytes=[0-9]{1,19}-[0-9]{0,19}", self.headers["Range"]
            ):
                return self.finish_empty(416)
            headers["Range"] = self.headers["Range"]
        conn.request(
            "GET" if manifest else self.command,
            f"/v2/{repo}/{kind}/{ref}",
            headers=headers,
        )
        with conn.getresponse() as src:
            if src.status != 200 and not (src.status == 206 and "Range" in headers):
                return self.finish_empty(404 if src.status == 404 else 502)
            # An explicit digest is immutable. For tags only the approved
            # official repository on Docker Hub is authoritative.
            digest = (
                ref
                if DIGEST.fullmatch(ref)
                else src.getheader("Docker-Content-Digest", "")
            )
            if (
                not DIGEST.fullmatch(digest)
                or src.getheader("Docker-Content-Digest", digest) != digest
            ):
                raise ValueError("digest mismatch")
            if manifest:
                data = src.read(LIMIT + 1)
                if (
                    len(data) > LIMIT
                    or "sha256:" + hashlib.sha256(data).hexdigest() != digest
                ):
                    raise ValueError("manifest mismatch")
                length = len(data)
            else:
                length = int(src.getheader("Content-Length", "-1"))
                if length < 0 or (
                    src.status == 206 and not src.getheader("Content-Range")
                ):
                    raise ValueError("invalid blob length or range")
            self.started = True
            self.send_response(src.status)
            self.send_header("Content-Length", str(length))
            self.send_header("Docker-Content-Digest", digest)
            for name in ("Content-Type", "Content-Range", "Accept-Ranges"):
                value = src.getheader(name)
                if value:
                    self.send_header(name, value)
            self.end_headers()
            if self.command != "HEAD":
                if manifest:
                    self.wfile.write(data)
                else:
                    # BuildKit verifies blob digests after streaming/range assembly.
                    remaining = length
                    while remaining:
                        chunk = src.read(min(remaining, 65536))
                        if not chunk:
                            raise http.client.IncompleteRead(b"")
                        self.wfile.write(chunk)
                        remaining -= len(chunk)
            print(
                json.dumps(
                    dict(
                        event="reuse",
                        repo=repo.removeprefix("library/"),
                        upstream=conn.host,
                        digest=digest,
                        kind=kind,
                        method=self.command,
                        status=src.status,
                    )
                ),
                flush=True,
            )


if __name__ == "__main__":
    server = Mirror(
        ("", 8080),
        os.environ["HUB_CACHE"],
        os.environ["POLICY_FILE"],
        acr=os.getenv("ACR_CACHE"),
        acr_policy=os.getenv("ACR_POLICY_FILE"),
    )

    # Close the listener on termination and let in-flight streams finish.
    def stop(*_):
        threading.Thread(target=server.shutdown, daemon=True).start()

    signal.signal(signal.SIGTERM, stop)
    with server:
        server.serve_forever()
