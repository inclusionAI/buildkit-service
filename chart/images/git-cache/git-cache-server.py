#!/usr/bin/env python3
import fcntl
import os
import re
import signal
import shutil
import subprocess
import sys
import threading
import time
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlsplit

CACHE_ROOT = Path(os.environ.get("GIT_CACHE_ROOT", "/var/cache/git-mirror"))
PORT = int(os.environ.get("GIT_CACHE_PORT", "8080"))
HEALTH_PORT = int(os.environ.get("GIT_CACHE_HEALTH_PORT", "8081"))
MAX_HANDLER_THREADS = int(os.environ.get("GIT_CACHE_MAX_HANDLER_THREADS", "256"))
MAX_ACTIVE_REQUESTS = int(os.environ.get("GIT_CACHE_MAX_ACTIVE_REQUESTS", "64"))
BUSY_TIMEOUT_SECONDS = int(os.environ.get("GIT_CACHE_BUSY_TIMEOUT_SECONDS", "30"))
UPSTREAM_SCHEME = os.environ.get("GIT_CACHE_UPSTREAM_SCHEME", "https")
# Upper bound for a single upstream git command (clone --mirror / remote
# update). The old hardcoded 1800s was not enough for huge repos (e.g. the
# elastic/kibana mirror is >10GB), so every first-time clone timed out and
# clients kept getting 502 on info/refs.
GIT_TIMEOUT_SECONDS = int(os.environ.get("GIT_CACHE_GIT_TIMEOUT_SECONDS", "7200"))
ERROR_COOLDOWN_SECONDS = int(os.environ.get("GIT_CACHE_ERROR_COOLDOWN_SECONDS", "60"))
# Keep a separate clone gate inside the all-request admission gate. This avoids
# letting several large first-time clones consume the whole request budget.
MAX_CONCURRENT_CLONES = int(os.environ.get("GIT_CACHE_MAX_CONCURRENT_CLONES", "2"))
# Bound per-request pack-objects memory. git-http-backend execs git-upload-pack
# -> git pack-objects, which without limits spins up one delta-search window per
# thread and can use several GB on large repos. Capping threads and the per-pack
# window/delta-cache keeps each concurrent fetch within a predictable envelope so
# the container stays under its memory limit instead of being OOM-killed.
PACK_THREADS = os.environ.get("GIT_CACHE_PACK_THREADS", "1")
PACK_WINDOW_MEMORY = os.environ.get("GIT_CACHE_PACK_WINDOW_MEMORY", "256m")
PACK_DELTA_CACHE_SIZE = os.environ.get("GIT_CACHE_PACK_DELTA_CACHE_SIZE", "128m")
# Size-based GC. Refresh policy never deletes mirrors, so the store otherwise
# grows without bound, eventually tripping the volume sizeLimit and evicting
# the whole pod. When usage crosses the high-water mark we evict least-recently
# accessed mirrors down to GC_TARGET_RATIO * high-water. 0 disables GC.
MAX_DISK_BYTES = int(os.environ.get("GIT_CACHE_MAX_DISK_BYTES", "0"))
GC_INTERVAL_SECONDS = int(os.environ.get("GIT_CACHE_GC_INTERVAL_SECONDS", "300"))
GC_TARGET_RATIO = float(os.environ.get("GIT_CACHE_GC_TARGET_RATIO", "0.8"))
# Touching an access stamp on every smart-HTTP request creates needless metadata
# traffic (a clone has both info/refs and upload-pack requests). Minute-level
# precision is sufficient for LRU ordering while keeping hot-cache writes low.
ACCESS_TOUCH_INTERVAL_SECONDS = int(
    os.environ.get("GIT_CACHE_ACCESS_TOUCH_INTERVAL_SECONDS", "60")
)
HOST_RE = re.compile(r"^[a-z0-9][a-z0-9.-]*(?::[0-9]{1,5})?$")
REPO_RE = re.compile(r"^/(?:((?:cache|fresh))/)?([^/]+)/(.+?\.git)(/.*)?$")


class UnlimitedSemaphore:
    """Semaphore-compatible no-op gate used when a limit is zero or negative."""

    def acquire(self, timeout=None):
        return True

    def release(self):
        return None

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, exc_type, exc, tb):
        self.release()
        return False


ACTIVE_REQUESTS = (
    threading.BoundedSemaphore(MAX_ACTIVE_REQUESTS)
    if MAX_ACTIVE_REQUESTS > 0
    else UnlimitedSemaphore()
)
ACTIVE_CLONES = (
    threading.BoundedSemaphore(MAX_CONCURRENT_CLONES)
    if MAX_CONCURRENT_CLONES > 0
    else UnlimitedSemaphore()
)


class Metrics:
    """Small in-process Prometheus collector with no external dependency."""

    def __init__(self):
        self.lock = threading.Lock()
        self.responses = {}
        self.cache_hits = 0
        self.cache_misses = 0
        self.busy_rejections = 0
        self.active_requests = 0
        self.waiting_requests = 0
        self.active_clones = 0
        self.cached_errors = 0
        self.cache_used_bytes = 0
        self.cache_repositories = 0
        self.gc_active = 0
        self.gc_runs = 0
        self.gc_evictions = 0
        self.gc_freed_bytes = 0
        self.gc_errors = 0
        self.gc_duration_seconds = 0.0
        self.oldest_access_age_seconds = 0.0

    def response(self, status):
        with self.lock:
            self.responses[status] = self.responses.get(status, 0) + 1

    def cache_request(self, hit):
        with self.lock:
            if hit:
                self.cache_hits += 1
            else:
                self.cache_misses += 1

    def adjust(self, name, delta):
        with self.lock:
            setattr(self, name, max(0, getattr(self, name) + delta))

    def busy(self):
        with self.lock:
            self.busy_rejections += 1

    def cached_error(self):
        with self.lock:
            self.cached_errors += 1

    def cache_stats(self, used_bytes, repositories):
        with self.lock:
            self.cache_used_bytes = max(0, used_bytes)
            self.cache_repositories = max(0, repositories)

    def gc_started(self):
        with self.lock:
            self.gc_active = 1

    def gc_finished(self, evictions, freed_bytes, duration_seconds, oldest_access_age):
        with self.lock:
            self.gc_active = 0
            self.gc_runs += 1
            self.gc_evictions += max(0, evictions)
            self.gc_freed_bytes += max(0, freed_bytes)
            self.gc_duration_seconds = max(0.0, duration_seconds)
            self.oldest_access_age_seconds = max(0.0, oldest_access_age)

    def gc_failed(self):
        with self.lock:
            self.gc_active = 0
            self.gc_errors += 1

    def render(self):
        with self.lock:
            responses = dict(self.responses)
            values = {
                "cache_hits": self.cache_hits,
                "cache_misses": self.cache_misses,
                "busy_rejections": self.busy_rejections,
                "active_requests": self.active_requests,
                "waiting_requests": self.waiting_requests,
                "active_clones": self.active_clones,
                "cached_errors": self.cached_errors,
                "cache_used_bytes": self.cache_used_bytes,
                "cache_repositories": self.cache_repositories,
                "gc_active": self.gc_active,
                "gc_runs": self.gc_runs,
                "gc_evictions": self.gc_evictions,
                "gc_freed_bytes": self.gc_freed_bytes,
                "gc_errors": self.gc_errors,
                "gc_duration_seconds": self.gc_duration_seconds,
                "oldest_access_age_seconds": self.oldest_access_age_seconds,
            }
        lines = [
            "# HELP git_cache_request_count_total All Git HTTP responses.",
            "# TYPE git_cache_request_count_total counter",
            "git_cache_request_count_total %d" % sum(responses.values()),
            "# HELP git_cache_failed_requests_total Git HTTP 5xx responses.",
            "# TYPE git_cache_failed_requests_total counter",
            "git_cache_failed_requests_total %d" % sum(
                count for status, count in responses.items() if status >= 500
            ),
            "# HELP git_cache_requests_total Git HTTP responses by status code.",
            "# TYPE git_cache_requests_total counter",
        ]
        for status in sorted(responses):
            lines.append('git_cache_requests_total{code="%d"} %d' % (status, responses[status]))
        lines.extend(
            [
                "# HELP git_cache_cache_hits_total Requests whose bare mirror existed at admission.",
                "# TYPE git_cache_cache_hits_total counter",
                "git_cache_cache_hits_total %d" % values["cache_hits"],
                "# HELP git_cache_cache_misses_total Requests whose bare mirror did not exist at admission.",
                "# TYPE git_cache_cache_misses_total counter",
                "git_cache_cache_misses_total %d" % values["cache_misses"],
                "# HELP git_cache_busy_rejections_total Requests rejected because admission stayed full.",
                "# TYPE git_cache_busy_rejections_total counter",
                "git_cache_busy_rejections_total %d" % values["busy_rejections"],
                "# HELP git_cache_active_requests Requests holding an admission slot.",
                "# TYPE git_cache_active_requests gauge",
                "git_cache_active_requests %d" % values["active_requests"],
                "# HELP git_cache_waiting_requests Requests waiting for an admission slot.",
                "# TYPE git_cache_waiting_requests gauge",
                "git_cache_waiting_requests %d" % values["waiting_requests"],
                "# HELP git_cache_active_clones First-time upstream mirror clones in progress.",
                "# TYPE git_cache_active_clones gauge",
                "git_cache_active_clones %d" % values["active_clones"],
                "# HELP git_cache_cached_errors_total Requests coalesced behind a recent upstream failure.",
                "# TYPE git_cache_cached_errors_total counter",
                "git_cache_cached_errors_total %d" % values["cached_errors"],
                "# HELP git_cache_used_bytes Bytes used by the bare-mirror cache.",
                "# TYPE git_cache_used_bytes gauge",
                "git_cache_used_bytes %d" % values["cache_used_bytes"],
                "# HELP git_cache_capacity_bytes Configured cache high-water capacity.",
                "# TYPE git_cache_capacity_bytes gauge",
                "git_cache_capacity_bytes %d" % MAX_DISK_BYTES,
                "# HELP git_cache_repositories Number of cached bare repositories.",
                "# TYPE git_cache_repositories gauge",
                "git_cache_repositories %d" % values["cache_repositories"],
                "# HELP git_cache_gc_active Whether a capacity GC cycle is active.",
                "# TYPE git_cache_gc_active gauge",
                "git_cache_gc_active %d" % values["gc_active"],
                "# HELP git_cache_gc_runs_total Capacity GC cycles that crossed the high watermark.",
                "# TYPE git_cache_gc_runs_total counter",
                "git_cache_gc_runs_total %d" % values["gc_runs"],
                "# HELP git_cache_gc_evictions_total Bare repositories removed by capacity GC.",
                "# TYPE git_cache_gc_evictions_total counter",
                "git_cache_gc_evictions_total %d" % values["gc_evictions"],
                "# HELP git_cache_gc_freed_bytes_total Bytes attributed to repositories removed by capacity GC.",
                "# TYPE git_cache_gc_freed_bytes_total counter",
                "git_cache_gc_freed_bytes_total %d" % values["gc_freed_bytes"],
                "# HELP git_cache_gc_errors_total Capacity GC failures.",
                "# TYPE git_cache_gc_errors_total counter",
                "git_cache_gc_errors_total %d" % values["gc_errors"],
                "# HELP git_cache_gc_duration_seconds Duration of the latest capacity GC cycle.",
                "# TYPE git_cache_gc_duration_seconds gauge",
                "git_cache_gc_duration_seconds %.6f" % values["gc_duration_seconds"],
                "# HELP git_cache_oldest_access_age_seconds Age of the least recently accessed cached repository.",
                "# TYPE git_cache_oldest_access_age_seconds gauge",
                "git_cache_oldest_access_age_seconds %.3f" % values["oldest_access_age_seconds"],
            ]
        )
        return "\n".join(lines) + "\n"


METRICS = Metrics()


def log(msg):
    sys.stdout.write(msg if msg.endswith("\n") else msg + "\n")
    sys.stdout.flush()


def pack_config_env():
    """git config key/value pairs (as GIT_CONFIG_* env) that bound pack memory.

    These are picked up by git-http-backend and propagate to the git-upload-pack
    / git pack-objects it execs, so the cap applies to the actual fetch packing.
    """
    pairs = [
        ("pack.threads", PACK_THREADS),
        ("pack.windowMemory", PACK_WINDOW_MEMORY),
        ("pack.deltaCacheSize", PACK_DELTA_CACHE_SIZE),
    ]
    env = {"GIT_CONFIG_COUNT": str(len(pairs))}
    for i, (key, value) in enumerate(pairs):
        env[f"GIT_CONFIG_KEY_{i}"] = key
        env[f"GIT_CONFIG_VALUE_{i}"] = value
    return env


def run_git(args, cwd=None):
    # pack_config_env also caps clone-side memory: git index-pack honors
    # pack.threads, keeping first-time mirror clones of huge repos bounded.
    env = os.environ.copy()
    env.update(pack_config_env())
    return subprocess.run(
        ["git", *args],
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        timeout=GIT_TIMEOUT_SECONDS,
    )


def safe_repo_parts(path):
    match = REPO_RE.match(path)
    if not match:
        return None
    mode = match.group(1) or "cache"
    host = match.group(2).lower()
    repo = match.group(3).strip("/")
    suffix = match.group(4) or ""
    if not HOST_RE.match(host) or ".." in host.split(":", 1)[0].split("."):
        raise ValueError("invalid host")
    if ":" in host:
        port = int(host.rsplit(":", 1)[1])
        if port < 1 or port > 65535:
            raise ValueError("invalid host port")
    parts = repo.split("/")
    if any(part in ("", ".", "..") for part in parts):
        raise ValueError("invalid repository path")
    return mode, host, repo, suffix


def repo_paths(host, repo):
    repo_path = CACHE_ROOT / host / repo
    stamp_path = CACHE_ROOT / host / (repo + ".last_fetch")
    lock_key = (host + "/" + repo).replace("/", "__")
    lock_path = CACHE_ROOT / ".locks" / (lock_key + ".lock")
    return repo_path, stamp_path, lock_path


def access_stamp_path(repo_path):
    return repo_path.parent / (repo_path.name + ".last_access")


def error_stamp_path(repo_path):
    return repo_path.parent / (repo_path.name + ".last_error")


def recent_clone_error(repo_path):
    """Return a recent clone error, or None when an upstream retry is due."""
    path = error_stamp_path(repo_path)
    try:
        if ERROR_COOLDOWN_SECONDS <= 0:
            return None
        if time.time() - path.stat().st_mtime > ERROR_COOLDOWN_SECONDS:
            path.unlink(missing_ok=True)
            return None
        message = path.read_text(errors="replace").strip()
        return message or "recent upstream clone failed"
    except FileNotFoundError:
        return None
    except OSError:
        return None


def record_clone_error(repo_path, message):
    try:
        path = error_stamp_path(repo_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(str(message)[:4096])
    except OSError as exc:
        log("git-cache singleflight: cannot record clone error for %s: %s" % (repo_path, exc))


def clear_clone_error(repo_path):
    try:
        error_stamp_path(repo_path).unlink(missing_ok=True)
    except OSError:
        pass


def touch_access_stamp(repo_path):
    stamp_path = access_stamp_path(repo_path)
    try:
        if (
            ACCESS_TOUCH_INTERVAL_SECONDS > 0
            and stamp_path.exists()
            and time.time() - stamp_path.stat().st_mtime < ACCESS_TOUCH_INTERVAL_SECONDS
        ):
            return
        stamp_path.touch()
    except OSError as exc:
        # Access tracking must never turn an otherwise healthy cache hit into a
        # client failure. Capacity GC can fall back to last-fetch/repo mtime.
        log("git-cache lru: cannot touch %s: %s" % (stamp_path, exc))


@contextmanager
def mirror_read_lock(lock_path):
    """Hold a shared repository lock while git-http-backend reads it."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with open(lock_path, "w") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_SH)
        try:
            yield
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


def repo_exists(repo_path):
    return (repo_path / "objects").is_dir()


def should_refresh_path(mode, method, path):
    # Smart HTTP discovers refs through info/refs. Refreshing before every
    # git-upload-pack POST would perform multiple upstream updates for one
    # clone/fetch. Plain and /cache paths intentionally never refresh; /fresh
    # is the only explicit refresh trigger.
    return mode == "fresh" and method == "GET" and path.endswith("/info/refs")


def ensure_mirror(host, repo, refresh=True):
    repo_path, stamp_path, lock_path = repo_paths(host, repo)
    upstream = f"{UPSTREAM_SCHEME}://{host}/{repo}"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    repo_path.parent.mkdir(parents=True, exist_ok=True)

    if repo_exists(repo_path) and not refresh:
        return repo_path

    with open(lock_path, "w") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        exists = repo_exists(repo_path)

        if not exists:
            cached_error = recent_clone_error(repo_path)
            if cached_error is not None:
                METRICS.cached_error()
                raise RuntimeError(cached_error)
            tmp_path = repo_path.with_suffix(repo_path.suffix + f".tmp.{os.getpid()}")
            if tmp_path.exists():
                shutil.rmtree(tmp_path)
            try:
                with ACTIVE_CLONES:
                    METRICS.adjust("active_clones", 1)
                    try:
                        result = run_git(["clone", "--mirror", upstream, str(tmp_path)])
                    finally:
                        METRICS.adjust("active_clones", -1)
            except BaseException:
                # subprocess.TimeoutExpired (and anything else) must not leak
                # a partial tmp clone onto the volume.
                shutil.rmtree(tmp_path, ignore_errors=True)
                record_clone_error(repo_path, "git clone --mirror timed out or was interrupted")
                raise
            if result.returncode != 0:
                shutil.rmtree(tmp_path, ignore_errors=True)
                message = result.stderr.strip() or "git clone --mirror failed"
                record_clone_error(repo_path, message)
                raise RuntimeError(message)
            tmp_path.replace(repo_path)
            clear_clone_error(repo_path)
            stamp_path.parent.mkdir(parents=True, exist_ok=True)
            stamp_path.touch()
            return repo_path

        if refresh:
            run_git(["remote", "set-url", "origin", upstream], cwd=repo_path)
            # If refresh fails (non-zero exit or timeout), keep serving the
            # stale mirror. A stale cache is preferable to failing the client;
            # a later explicit /fresh request can retry.
            try:
                run_git(["remote", "update", "--prune", "--tags"], cwd=repo_path)
            except subprocess.TimeoutExpired:
                log(f"refresh of {host}/{repo} timed out; serving stale mirror")
            stamp_path.touch()
        return repo_path


def parse_cgi_headers(header_bytes):
    header_text = header_bytes.decode("iso-8859-1", "replace")
    status = 200
    headers = []
    for line in header_text.splitlines():
        if not line or ":" not in line:
            continue
        key, value = line.split(":", 1)
        key = key.strip()
        value = value.strip()
        if key.lower() == "status":
            try:
                status = int(value.split()[0])
            except (ValueError, IndexError):
                status = 200
        else:
            headers.append((key, value))
    return status, headers


class Handler(BaseHTTPRequestHandler):
    server_version = "git-cache/1.0"

    def do_GET(self):
        self.handle_git()

    def do_POST(self):
        self.handle_git()

    def handle_git(self):
        control_path = urlsplit(self.path).path
        self._track_response_metrics = control_path not in {"/healthz", "/metrics"}
        if control_path == "/healthz":
            self.respond_text(200, "ok\n")
            return
        if control_path == "/metrics":
            self.respond_text(200, METRICS.render(), "text/plain; version=0.0.4")
            return
        self.handle_git_request()

    def handle_git_request(self):
        parsed = urlsplit(self.path)
        try:
            parts = safe_repo_parts(parsed.path)
            if parts is None:
                self.respond_text(404, "expected /<host>/<owner>/<repo>.git/...\n")
                return
            mode, host, repo, suffix = parts
            backend_path = f"/{host}/{repo}{suffix}"
            refresh = should_refresh_path(mode, self.command, backend_path)
            repo_path, _stamp_path, _lock_path = repo_paths(host, repo)
            METRICS.cache_request(repo_exists(repo_path))
            # The repository lock is the singleflight boundary: one request
            # performs a cold clone/refresh and every follower reuses it. Do
            # this before taking a backend slot so followers for one cold repo
            # cannot starve unrelated warm repositories or trigger busy 503s.
            ensure_mirror(host, repo, refresh=refresh)
        except ValueError as exc:
            self.respond_text(403, f"{exc}\n")
            return
        except Exception as exc:
            self.respond_text(502, f"upstream mirror error: {exc}\n")
            return

        # This gate bounds expensive upload-pack/pack-objects subprocesses. A
        # non-positive timeout applies transport backpressure instead of
        # rejecting valid work; a positive timeout remains an emergency fuse.
        METRICS.adjust("waiting_requests", 1)
        if BUSY_TIMEOUT_SECONDS > 0:
            acquired = ACTIVE_REQUESTS.acquire(timeout=BUSY_TIMEOUT_SECONDS)
        else:
            acquired = ACTIVE_REQUESTS.acquire()
        METRICS.adjust("waiting_requests", -1)
        if not acquired:
            METRICS.busy()
            self.respond_text(503, "git cache is busy\n")
            return
        METRICS.adjust("active_requests", 1)
        try:
            # ensure_mirror releases its exclusive clone/refresh lock before it
            # returns. Reacquire a shared lease for the full upload-pack so GC
            # cannot remove a hot repository underneath git-http-backend. If GC
            # won the small hand-off race, recreate the mirror and retry once.
            for attempt in range(2):
                with mirror_read_lock(_lock_path):
                    if repo_exists(repo_path):
                        touch_access_stamp(repo_path)
                        self.serve_backend(parsed, backend_path)
                        break
                if attempt == 0:
                    try:
                        ensure_mirror(host, repo, refresh=False)
                    except Exception as exc:
                        self.respond_text(502, f"upstream mirror error: {exc}\n")
                        return
            else:
                self.respond_text(503, "git cache repository was concurrently evicted\n")
        finally:
            METRICS.adjust("active_requests", -1)
            ACTIVE_REQUESTS.release()

    def serve_backend(self, parsed, backend_path):

        body = b""
        if self.command == "POST":
            content_length = int(self.headers.get("Content-Length", "0") or "0")
            body = self.rfile.read(content_length)

        env = os.environ.copy()
        env.update(
            {
                "GIT_PROJECT_ROOT": str(CACHE_ROOT),
                "GIT_HTTP_EXPORT_ALL": "1",
                "REQUEST_METHOD": self.command,
                "PATH_INFO": backend_path,
                "QUERY_STRING": parsed.query,
                "CONTENT_TYPE": self.headers.get("Content-Type", ""),
                "CONTENT_LENGTH": str(len(body)),
                "REMOTE_USER": "",
                "REMOTE_ADDR": self.client_address[0],
                "SERVER_PROTOCOL": self.request_version,
                "GATEWAY_INTERFACE": "CGI/1.1",
                "HTTP_GIT_PROTOCOL": self.headers.get("Git-Protocol", ""),
            }
        )
        # Cap pack-objects memory for this fetch (see pack_config_env).
        env.update(pack_config_env())

        proc = subprocess.Popen(
            ["git", "http-backend"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=env,
            # A disconnected client must terminate upload-pack and every
            # pack-objects descendant as one unit, not just the direct child.
            start_new_session=True,
        )
        assert proc.stdin is not None
        assert proc.stdout is not None
        assert proc.stderr is not None
        try:
            proc.stdin.write(body)
            proc.stdin.close()

            header = bytearray()
            split_marker = None
            while True:
                chunk = proc.stdout.read(1)
                if not chunk:
                    break
                header.extend(chunk)
                if header.endswith(b"\r\n\r\n"):
                    split_marker = b"\r\n\r\n"
                    break
                if header.endswith(b"\n\n"):
                    split_marker = b"\n\n"
                    break
                if len(header) > 65536:
                    self.respond_text(502, "invalid git-http-backend response\n")
                    return

            if split_marker is None:
                proc.wait(timeout=10)
                stderr = proc.stderr.read(4096).decode("utf-8", "replace").strip()
                detail = stderr or "no stderr"
                self.respond_text(502, f"empty git-http-backend response: {detail}\n")
                return

            raw_header = bytes(header[: -len(split_marker)])
            status, headers = parse_cgi_headers(raw_header)
            self.send_response(status)
            for key, value in headers:
                if key.lower() not in {"status", "connection", "transfer-encoding"}:
                    self.send_header(key, value)
            self.end_headers()

            while True:
                chunk = proc.stdout.read(1024 * 64)
                if not chunk:
                    break
                self.wfile.write(chunk)
            proc.wait()
        finally:
            # A client can time out while git-upload-pack is still producing a
            # pack. Reap it immediately instead of leaving the child and its
            # pipes/file cache alive until the container is restarted.
            if proc.poll() is None:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                log(f"git-http-backend pid {proc.pid} did not exit after kill")

    def send_response(self, code, message=None):
        if getattr(self, "_track_response_metrics", False):
            METRICS.response(code)
        super().send_response(code, message)

    def respond_text(self, status, body, content_type="text/plain; charset=utf-8"):
        data = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        sys.stdout.write("%s - %s\n" % (self.address_string(), fmt % args))
        sys.stdout.flush()


class BoundedThreadingHTTPServer(ThreadingHTTPServer):
    """Bound handler threads and let TCP provide backpressure under a burst."""

    daemon_threads = True
    request_queue_size = 1024

    def __init__(self, server_address, handler_class):
        super().__init__(server_address, handler_class)
        self._handler_slots = (
            threading.BoundedSemaphore(MAX_HANDLER_THREADS)
            if MAX_HANDLER_THREADS > 0
            else UnlimitedSemaphore()
        )

    def process_request(self, request, client_address):
        self._handler_slots.acquire()
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._handler_slots.release()
            raise

    def process_request_thread(self, request, client_address):
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._handler_slots.release()


class ControlHandler(BaseHTTPRequestHandler):
    """Health and metrics stay responsive even when the Git listener is full."""

    def do_GET(self):
        path = urlsplit(self.path).path
        if path == "/healthz":
            self.respond_text(200, "ok\n")
        elif path == "/metrics":
            self.respond_text(200, METRICS.render(), "text/plain; version=0.0.4")
        else:
            self.respond_text(404, "not found\n")

    def respond_text(self, status, body, content_type="text/plain; charset=utf-8"):
        data = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        return


def dir_size_bytes(path):
    total = 0
    for root, _dirs, files in os.walk(path, onerror=lambda _e: None):
        for name in files:
            try:
                total += os.lstat(os.path.join(root, name)).st_size
            except OSError:
                pass
    return total


def list_mirrors():
    """Return [(last_access_mtime, repo_path), ...] for every cached mirror."""
    mirrors = []
    if not CACHE_ROOT.is_dir():
        return mirrors
    for host_dir in CACHE_ROOT.iterdir():
        if not host_dir.is_dir() or host_dir.name == ".locks":
            continue
        for repo_path in host_dir.rglob("*.git"):
            if not repo_exists(repo_path):
                continue
            stamp_path = repo_path.parent / (repo_path.name + ".last_fetch")
            access_path = access_stamp_path(repo_path)
            try:
                if access_path.exists():
                    mtime = access_path.stat().st_mtime
                elif stamp_path.exists():
                    mtime = stamp_path.stat().st_mtime
                else:
                    mtime = repo_path.stat().st_mtime
            except OSError:
                continue
            mirrors.append((mtime, repo_path))
    return mirrors


def evict_mirror(repo_path):
    """Delete a mirror under its lock. Returns bytes freed (0 if skipped)."""
    try:
        rel = repo_path.relative_to(CACHE_ROOT).parts
    except ValueError:
        return 0
    if len(rel) < 2:
        return 0
    host = rel[0]
    repo = "/".join(rel[1:])
    _repo_path, stamp_path, lock_path = repo_paths(host, repo)
    access_path = access_stamp_path(repo_path)
    if not lock_path.exists():
        # No lock file yet means the repo was never served through the normal
        # path; create one so we can serialize against a concurrent clone.
        lock_path.parent.mkdir(parents=True, exist_ok=True)
        lock_path.touch()
    with open(lock_path, "w") as lock_file:
        try:
            fcntl.flock(lock_file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            # Busy (being fetched/refreshed) — skip, try again next cycle.
            return 0
        if not repo_exists(repo_path):
            return 0
        freed = dir_size_bytes(repo_path)
        shutil.rmtree(repo_path, ignore_errors=True)
        try:
            stamp_path.unlink()
        except OSError:
            pass
        try:
            access_path.unlink()
        except OSError:
            pass
        return freed


def gc_stale_tmp():
    """Remove leftover *.tmp.* clone dirs (e.g. after an OOM kill).

    A live clone keeps updating file mtimes, so only dirs untouched for longer
    than the git command timeout are safe to delete.
    """
    if not CACHE_ROOT.is_dir():
        return
    cutoff = time.time() - GIT_TIMEOUT_SECONDS
    for host_dir in CACHE_ROOT.iterdir():
        if not host_dir.is_dir() or host_dir.name == ".locks":
            continue
        for tmp_path in host_dir.rglob("*.git.tmp.*"):
            if not tmp_path.is_dir():
                continue
            try:
                newest = max(
                    (os.lstat(os.path.join(root, name)).st_mtime
                     for root, _dirs, files in os.walk(tmp_path)
                     for name in files),
                    default=tmp_path.stat().st_mtime,
                )
            except OSError:
                continue
            if newest < cutoff:
                log(f"git-cache gc: removing stale tmp clone {tmp_path}")
                shutil.rmtree(tmp_path, ignore_errors=True)


def gc_once():
    gc_stale_tmp()
    total = dir_size_bytes(CACHE_ROOT)
    mirrors = list_mirrors()
    METRICS.cache_stats(total, len(mirrors))
    if MAX_DISK_BYTES <= 0:
        return
    if total <= MAX_DISK_BYTES:
        return
    started = time.monotonic()
    METRICS.gc_started()
    target = int(MAX_DISK_BYTES * GC_TARGET_RATIO)
    mirrors.sort(key=lambda item: item[0])  # least-recently accessed first
    oldest_access_age = time.time() - mirrors[0][0] if mirrors else 0
    freed_total = 0
    evicted = 0
    for _mtime, repo_path in mirrors:
        if total - freed_total <= target:
            break
        freed = evict_mirror(repo_path)
        if freed:
            freed_total += freed
            evicted += 1
    log(
        "git-cache gc: usage=%d high=%d target=%d evicted=%d freed=%d"
        % (total, MAX_DISK_BYTES, target, evicted, freed_total)
    )
    METRICS.cache_stats(max(total - freed_total, 0), max(len(mirrors) - evicted, 0))
    METRICS.gc_finished(
        evicted,
        freed_total,
        time.monotonic() - started,
        oldest_access_age,
    )


def gc_loop():
    while True:
        try:
            gc_once()
        except Exception as exc:  # never let the janitor die
            METRICS.gc_failed()
            log("git-cache gc error: %s" % exc)
        time.sleep(max(GC_INTERVAL_SECONDS, 30))


def main():
    CACHE_ROOT.mkdir(parents=True, exist_ok=True)
    janitor = threading.Thread(target=gc_loop, name="git-cache-gc", daemon=True)
    janitor.start()
    if MAX_DISK_BYTES > 0:
        log(
            "git-cache gc enabled: high=%d target_ratio=%.2f interval=%ds"
            % (MAX_DISK_BYTES, GC_TARGET_RATIO, GC_INTERVAL_SECONDS)
        )
    control_server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), ControlHandler)
    control_server.daemon_threads = True
    control_thread = threading.Thread(
        target=control_server.serve_forever,
        name="git-cache-control",
        daemon=True,
    )
    control_thread.start()
    server = BoundedThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    server.serve_forever()


if __name__ == "__main__":
    main()
