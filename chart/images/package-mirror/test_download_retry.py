"""Exercise the embedded Proxpi transport using a loopback origin."""
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from textwrap import dedent

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


class Origin(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        status = self.server.codes.pop(0)
        self.send_response(status)
        if self.path == "/delay":
            self.send_header("Retry-After", "120")
        self.send_header("Content-Length", "0")
        self.end_headers()

    do_HEAD = do_GET
    do_POST = do_GET


class Downloads(unittest.TestCase):
    def test_retry(self):
        path = Path(__file__).parents[2] / "templates/package-mirror-configmap.yaml"
        source = path.read_text()
        start = source.index("    def _configure_downloads")
        end = source.index("    _configure_downloads(server", start)
        ns = {"HTTPAdapter": HTTPAdapter, "Retry": Retry}
        exec(dedent(source[start:end]), ns)
        with ThreadingHTTPServer(("127.0.0.1", 0), Origin) as origin, requests.Session() as session:
            session.trust_env = False
            ns["_configure_downloads"](session)
            threading.Thread(target=origin.serve_forever, daemon=True).start()
            try:
                origin.codes = [503]
                response = session.get(f"http://127.0.0.1:{origin.server_port}/delay", timeout=3)
                self.assertEqual(response.status_code, 503)
                for method, codes, expected in [
                    ("GET", [504, 200], 200),
                    ("GET", [500, 200], 200),
                    ("HEAD", [503, 200], 200),
                    ("GET", [502, 502], 502),
                    ("GET", [401], 401),
                    ("GET", [404], 404),
                    ("GET", [429], 429),
                    ("POST", [502], 502),
                ]:
                    origin.codes = codes.copy()
                    response = session.request(method, f"http://127.0.0.1:{origin.server_port}/", timeout=3)
                    self.assertEqual(response.status_code, expected)
                    self.assertEqual(origin.codes, [])
            finally:
                origin.shutdown()


if __name__ == "__main__":
    unittest.main()
