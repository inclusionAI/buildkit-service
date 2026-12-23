import importlib.util
import io
import os
import pathlib
import tempfile
import time
import unittest
from contextlib import nullcontext
from unittest import mock


MODULE_PATH = pathlib.Path(__file__).with_name("git-cache-server.py")
SPEC = importlib.util.spec_from_file_location("git_cache_server", MODULE_PATH)
git_cache_server = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(git_cache_server)


class RecordingSemaphore:
    def __init__(self, acquired):
        self.acquired = acquired
        self.acquire_timeouts = []
        self.release_count = 0

    def acquire(self, timeout=None):
        self.acquire_timeouts.append(timeout)
        return self.acquired

    def release(self):
        self.release_count += 1


class FakeHandler:
    path = "/github.com/example/repo.git/info/refs?service=git-upload-pack"
    command = "GET"

    def __init__(self):
        self.responses = []
        self.backend_calls = []

    def respond_text(self, status, body):
        self.responses.append((status, body))

    def serve_backend(self, parsed, backend_path):
        self.backend_calls.append((parsed, backend_path))


class AdmissionTests(unittest.TestCase):
    def test_unlimited_admission_does_not_reject_busy_requests(self):
        handler = FakeHandler()
        metrics = git_cache_server.Metrics()

        with mock.patch.object(git_cache_server, "METRICS", metrics), mock.patch.object(
            git_cache_server, "ACTIVE_REQUESTS", git_cache_server.UnlimitedSemaphore()
        ), mock.patch.object(
            git_cache_server, "ensure_mirror"
        ), mock.patch.object(
            git_cache_server, "repo_exists", return_value=True
        ), mock.patch.object(
            git_cache_server, "mirror_read_lock", return_value=nullcontext()
        ):
            git_cache_server.Handler.handle_git_request(handler)

        self.assertEqual(handler.responses, [])
        self.assertEqual(len(handler.backend_calls), 1)
        self.assertIn("git_cache_requests_total", metrics.render())
        self.assertNotIn("git_cache_requests_total{code=\"503\"}", metrics.render())

    def test_busy_emergency_fuse_runs_after_singleflight_mirror_path(self):
        handler = FakeHandler()
        gate = RecordingSemaphore(acquired=False)
        metrics = git_cache_server.Metrics()

        with mock.patch.object(git_cache_server, "METRICS", metrics), mock.patch.object(
            git_cache_server, "ACTIVE_REQUESTS", gate
        ), mock.patch.object(git_cache_server, "ensure_mirror") as ensure_mirror:
            git_cache_server.Handler.handle_git_request(handler)

        self.assertEqual(handler.responses, [(503, "git cache is busy\n")])
        self.assertEqual(gate.acquire_timeouts, [git_cache_server.BUSY_TIMEOUT_SECONDS])
        self.assertEqual(gate.release_count, 0)
        ensure_mirror.assert_called_once()
        rendered = metrics.render()
        self.assertIn("git_cache_busy_rejections_total 1", rendered)
        self.assertIn("git_cache_waiting_requests 0", rendered)
        self.assertIn("git_cache_active_requests 0", rendered)

    def test_mirror_failure_never_consumes_backend_slot(self):
        handler = FakeHandler()
        gate = RecordingSemaphore(acquired=True)

        with mock.patch.object(git_cache_server, "ACTIVE_REQUESTS", gate), mock.patch.object(
            git_cache_server, "ensure_mirror", side_effect=RuntimeError("upstream failed")
        ):
            git_cache_server.Handler.handle_git_request(handler)

        self.assertEqual(handler.responses, [(502, "upstream mirror error: upstream failed\n")])
        self.assertEqual(gate.acquire_timeouts, [])
        self.assertEqual(gate.release_count, 0)
        self.assertEqual(handler.backend_calls, [])

    def test_zero_busy_timeout_waits_instead_of_rejecting(self):
        handler = FakeHandler()
        gate = RecordingSemaphore(acquired=True)

        with mock.patch.object(git_cache_server, "ACTIVE_REQUESTS", gate), mock.patch.object(
            git_cache_server, "BUSY_TIMEOUT_SECONDS", 0
        ), mock.patch.object(git_cache_server, "ensure_mirror"), mock.patch.object(
            git_cache_server, "repo_exists", return_value=True
        ), mock.patch.object(
            git_cache_server, "mirror_read_lock", return_value=nullcontext()
        ):
            git_cache_server.Handler.handle_git_request(handler)

        self.assertEqual(gate.acquire_timeouts, [None])
        self.assertEqual(gate.release_count, 1)
        self.assertEqual(len(handler.backend_calls), 1)


class RefreshModeTests(unittest.TestCase):
    def test_plain_and_cache_paths_do_not_refresh(self):
        for path in (
            "/github.com/example/repo.git/info/refs",
            "/cache/github.com/example/repo.git/info/refs",
        ):
            mode, _host, _repo, suffix = git_cache_server.safe_repo_parts(path)
            self.assertFalse(git_cache_server.should_refresh_path(mode, "GET", suffix))

    def test_fresh_refreshes_only_info_refs_get(self):
        path = "/fresh/github.com/example/repo.git/info/refs"
        mode, _host, _repo, suffix = git_cache_server.safe_repo_parts(path)
        self.assertTrue(git_cache_server.should_refresh_path(mode, "GET", suffix))
        self.assertFalse(git_cache_server.should_refresh_path(mode, "POST", suffix))
        self.assertFalse(
            git_cache_server.should_refresh_path(mode, "POST", "/git-upload-pack")
        )

    def test_existing_mirror_refresh_is_explicit_and_not_ttl_gated(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            with mock.patch.object(git_cache_server, "CACHE_ROOT", root):
                repo_path, fetch_path, _lock_path = git_cache_server.repo_paths(
                    "github.com", "example/repo.git"
                )
                (repo_path / "objects").mkdir(parents=True)
                fetch_path.touch()
                result = mock.Mock(returncode=0, stderr="")
                with mock.patch.object(
                    git_cache_server, "run_git", return_value=result
                ) as run_git:
                    git_cache_server.ensure_mirror(
                        "github.com", "example/repo.git", refresh=False
                    )
                    run_git.assert_not_called()

                    git_cache_server.ensure_mirror(
                        "github.com", "example/repo.git", refresh=True
                    )

                self.assertEqual(run_git.call_count, 2)
                self.assertEqual(
                    run_git.call_args_list[1].args[0],
                    ["remote", "update", "--prune", "--tags"],
                )

    def test_failed_clone_is_singleflight_cached_for_followers(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = pathlib.Path(tmp)
            failed = mock.Mock(returncode=128, stderr="repository not found")
            metrics = git_cache_server.Metrics()
            with mock.patch.object(git_cache_server, "CACHE_ROOT", root), mock.patch.object(
                git_cache_server, "METRICS", metrics
            ), mock.patch.object(
                git_cache_server, "ERROR_COOLDOWN_SECONDS", 60
            ), mock.patch.object(
                git_cache_server, "run_git", return_value=failed
            ) as run_git:
                with self.assertRaisesRegex(RuntimeError, "repository not found"):
                    git_cache_server.ensure_mirror(
                        "github.com", "missing/repo.git", refresh=False
                    )
                with self.assertRaisesRegex(RuntimeError, "repository not found"):
                    git_cache_server.ensure_mirror(
                        "github.com", "missing/repo.git", refresh=False
                    )

            self.assertEqual(run_git.call_count, 1)
            self.assertIn("git_cache_cached_errors_total 1", metrics.render())


class FakeProcess:
    pid = 123

    def __init__(self):
        self.stdin = io.BytesIO()
        self.stdout = io.BytesIO(b"Content-Type: application/octet-stream\r\n\r\npayload")
        self.stderr = io.BytesIO()
        self.killed = False
        self.wait_count = 0

    def poll(self):
        return -9 if self.killed else None

    def kill(self):
        self.killed = True

    def wait(self, timeout=None):
        self.wait_count += 1
        return -9 if self.killed else 0


class BrokenWriter:
    def write(self, _data):
        raise BrokenPipeError("client disconnected")


class BackendHandler:
    command = "GET"
    headers = {}
    client_address = ("127.0.0.1", 12345)
    request_version = "HTTP/1.1"
    wfile = BrokenWriter()

    def send_response(self, _status):
        pass

    def send_header(self, _key, _value):
        pass

    def end_headers(self):
        pass


class BackendCleanupTests(unittest.TestCase):
    def test_client_disconnect_kills_and_reaps_backend(self):
        handler = BackendHandler()
        proc = FakeProcess()
        parsed = git_cache_server.urlsplit("/github.com/example/repo.git/git-upload-pack")

        with mock.patch.object(
            git_cache_server.subprocess, "Popen", return_value=proc
        ) as popen, mock.patch.object(git_cache_server.os, "killpg") as killpg:
            with self.assertRaises(BrokenPipeError):
                git_cache_server.Handler.serve_backend(
                    handler, parsed, "/github.com/example/repo.git/git-upload-pack"
                )

        self.assertTrue(popen.call_args.kwargs["start_new_session"])
        killpg.assert_called_once_with(proc.pid, git_cache_server.signal.SIGKILL)
        self.assertEqual(proc.wait_count, 1)


class MetricsTests(unittest.TestCase):
    def test_metrics_endpoint_bypasses_admission(self):
        class ControlHandler:
            path = "/metrics"

            def __init__(self):
                self.response = None

            def respond_text(self, status, body, content_type="text/plain"):
                self.response = status, body, content_type

            def handle_git_request(self):
                raise AssertionError("metrics must bypass git admission")

        handler = ControlHandler()
        git_cache_server.Handler.handle_git(handler)

        self.assertEqual(handler.response[0], 200)
        self.assertIn("git_cache_request_count_total", handler.response[1])
        self.assertEqual(handler.response[2], "text/plain; version=0.0.4")

    def test_metric_render_exposes_status_cache_and_pressure(self):
        metrics = git_cache_server.Metrics()
        metrics.response(200)
        metrics.response(503)
        metrics.cache_request(True)
        metrics.cache_request(False)
        metrics.adjust("active_requests", 2)
        metrics.adjust("waiting_requests", 3)
        metrics.adjust("active_clones", 1)
        metrics.cache_stats(1234, 7)

        rendered = metrics.render()
        self.assertIn("git_cache_request_count_total 2", rendered)
        self.assertIn("git_cache_failed_requests_total 1", rendered)
        self.assertIn('git_cache_requests_total{code="503"} 1', rendered)
        self.assertIn("git_cache_cache_hits_total 1", rendered)
        self.assertIn("git_cache_cache_misses_total 1", rendered)
        self.assertIn("git_cache_waiting_requests 3", rendered)
        self.assertIn("git_cache_used_bytes 1234", rendered)
        self.assertIn("git_cache_repositories 7", rendered)

    def test_metric_render_exposes_lru_gc_state(self):
        metrics = git_cache_server.Metrics()
        metrics.gc_started()
        self.assertIn("git_cache_gc_active 1", metrics.render())

        metrics.gc_finished(3, 4096, 1.25, 3600)
        rendered = metrics.render()
        self.assertIn("git_cache_gc_active 0", rendered)
        self.assertIn("git_cache_gc_runs_total 1", rendered)
        self.assertIn("git_cache_gc_evictions_total 3", rendered)
        self.assertIn("git_cache_gc_freed_bytes_total 4096", rendered)
        self.assertIn("git_cache_gc_duration_seconds 1.250000", rendered)
        self.assertIn("git_cache_oldest_access_age_seconds 3600.000", rendered)


class LruTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = pathlib.Path(self.tmp.name)
        self.root_patch = mock.patch.object(git_cache_server, "CACHE_ROOT", self.root)
        self.root_patch.start()

    def tearDown(self):
        self.root_patch.stop()
        self.tmp.cleanup()

    def make_repo(self):
        repo_path, fetch_path, lock_path = git_cache_server.repo_paths(
            "github.com", "example/repo.git"
        )
        (repo_path / "objects").mkdir(parents=True)
        (repo_path / "objects" / "pack").write_bytes(b"cache")
        fetch_path.touch()
        return repo_path, fetch_path, lock_path

    def test_lru_prefers_last_client_access_over_last_fetch(self):
        repo_path, fetch_path, _lock_path = self.make_repo()
        access_path = git_cache_server.access_stamp_path(repo_path)
        access_path.touch()
        os.utime(fetch_path, (100, 100))
        os.utime(access_path, (200, 200))

        mirrors = git_cache_server.list_mirrors()

        self.assertEqual(mirrors, [(200, repo_path)])

    def test_access_stamp_is_throttled(self):
        repo_path, _fetch_path, _lock_path = self.make_repo()
        access_path = git_cache_server.access_stamp_path(repo_path)
        access_path.touch()
        before = access_path.stat().st_mtime_ns

        with mock.patch.object(git_cache_server, "ACCESS_TOUCH_INTERVAL_SECONDS", 60):
            git_cache_server.touch_access_stamp(repo_path)

        self.assertEqual(access_path.stat().st_mtime_ns, before)

    def test_gc_skips_repository_held_by_active_reader(self):
        repo_path, _fetch_path, lock_path = self.make_repo()

        with git_cache_server.mirror_read_lock(lock_path):
            freed = git_cache_server.evict_mirror(repo_path)
            self.assertEqual(freed, 0)
            self.assertTrue(git_cache_server.repo_exists(repo_path))

        self.assertGreater(git_cache_server.evict_mirror(repo_path), 0)
        self.assertFalse(repo_path.exists())

    def test_capacity_gc_evicts_oldest_access_first(self):
        old_repo, _old_fetch, _old_lock = self.make_repo()
        new_repo, _new_fetch, _new_lock = git_cache_server.repo_paths(
            "github.com", "example/new.git"
        )
        (new_repo / "objects").mkdir(parents=True)
        (new_repo / "objects" / "pack").write_bytes(b"cache")
        old_access = git_cache_server.access_stamp_path(old_repo)
        new_access = git_cache_server.access_stamp_path(new_repo)
        old_access.touch()
        new_access.touch()
        os.utime(old_access, (100, 100))
        os.utime(new_access, (200, 200))
        metrics = git_cache_server.Metrics()

        with mock.patch.object(git_cache_server, "METRICS", metrics), mock.patch.object(
            git_cache_server, "MAX_DISK_BYTES", 9
        ), mock.patch.object(git_cache_server, "GC_TARGET_RATIO", 0.6):
            git_cache_server.gc_once()

        self.assertFalse(old_repo.exists())
        self.assertTrue(new_repo.exists())
        rendered = metrics.render()
        self.assertIn("git_cache_gc_runs_total 1", rendered)
        self.assertIn("git_cache_gc_evictions_total 1", rendered)


if __name__ == "__main__":
    unittest.main()
