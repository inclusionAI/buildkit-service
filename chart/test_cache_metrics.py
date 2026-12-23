"""Run with python3 chart/test_cache_metrics.py. Only the local chart is rendered."""

import os
from pathlib import Path
import subprocess
import tempfile
import textwrap
import threading
import tracemalloc
import types
import unittest
from unittest.mock import patch

CHART = Path(__file__).parent


def template(name):
    return subprocess.check_output([
        "helm", "template", "test", str(CHART),
        "--show-only", "templates/" + name + ".yaml",
    ], text=True)


class CacheMetrics(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        rendered = template("buildkitd-cache-metrics-configmap")
        cls.code = textwrap.dedent(rendered.split("dir-size-exporter.py: |\n", 1)[1])

    def setUp(self):
        self.mod = types.ModuleType("exporter")
        with patch.dict(os.environ, {"BACKGROUND_SCAN": "1", "TARGETS": "buildkit=/tmp",
                                     "METRIC_PREFIX": "buildkit_service"}, clear=True):
            exec(self.code, self.mod.__dict__)

    def test_probes(self):
        worker = template("deployment").split("- name: cache-metrics\n", 1)[1]
        self.assertIn("name: BACKGROUND_SCAN", worker)
        self.assertIn("livenessProbe:", worker)
        self.assertNotIn("readinessProbe:", worker)

    def test_nested_files_and_symlinks(self):
        with tempfile.TemporaryDirectory() as root:
            base = Path(root)
            (base / "a").mkdir()
            (base / "a/file").write_bytes(b"12345")
            (base / "a/loop").symlink_to(base)
            self.assertEqual(self.mod.scan(root), 5)
            self.mod.BACKGROUND = False
            self.assertEqual(self.mod.used_bytes(root), 5)
            self.mod.USED_BYTES_MODE = "filesystem"
            with patch.object(self.mod, "scan", side_effect=AssertionError):
                self.assertGreater(self.mod.used_bytes(root), 0)

    def test_wide_tree_bounded_memory(self):
        class Entry:
            st_size = 1
            def is_symlink(self):
                return False
            def is_dir(self, follow_symlinks):
                return False
            def stat(self, follow_symlinks):
                return self

        with patch.object(os, "scandir", return_value=(Entry() for _ in range(200000))):
            tracemalloc.start()
            try:
                self.assertEqual(self.mod.scan("root"), 200000)
                self.assertLess(tracemalloc.get_traced_memory()[1], 1024 * 1024)
            finally:
                tracemalloc.stop()

    def test_scrapes_do_not_start_scans(self):
        mod = self.mod
        active = threading.Event()
        release = threading.Event()

        def scan(path):
            active.set()
            release.wait(5)
            return 7

        def request(path):
            handler = object.__new__(mod.Handler)
            handler.path = path
            handler._respond = lambda status, _, body: result.append((status, body))
            handler.do_GET()

        result = []
        with patch.object(mod, "scan", side_effect=scan) as measured, \
             patch.object(mod, "time") as clock:
            clock.sleep.side_effect = SystemExit
            clock.time.return_value = 42
            worker = threading.Thread(target=mod.sample, daemon=True)
            worker.start()
            self.assertTrue(active.wait(2))
            request("/healthz")
            request("/metrics")
            self.assertEqual([x[0] for x in result], [200, 503])
            mod._snapshot = "previous"
            for _ in range(100):
                request("/metrics")
            self.assertEqual(result[2:], [(200, "previous")] * 100)
            clock.sleep.assert_not_called()
            release.set()
            worker.join(2)
            measured.assert_called_once()
            clock.sleep.assert_called_once_with(60)
            request("/metrics")
            self.assertIn('buildkit_service_cache_used_bytes{target="buildkit"} 7', result[-1][1])
            self.assertIn("cache_scan_timestamp_seconds 42", result[-1][1])


if __name__ == "__main__":
    unittest.main()
