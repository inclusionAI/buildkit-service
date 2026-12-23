"""Run on Linux with an existing apt-cacher-ng binary. No external repositories."""

import argparse
import hashlib
import random
import re
import socket
import socketserver
import subprocess
import tempfile
import threading
import time
from pathlib import Path


def payload(index):
    return bytes([65 + index]) * 29810


def response(index):
    body = payload(index)
    return (
        b"HTTP/1.1 200 OK\r\nContent-Length: %d\r\nContent-Type: application/octet-stream\r\n"
        b"Last-Modified: Sun, 01 Dec 2024 00:00:00 GMT\r\n\r\n" % len(body)
    ) + body


class Origin(socketserver.StreamRequestHandler):
    def handle(self):
        self.connection.settimeout(8)
        try:
            while True:
                data = bytearray()
                for _ in range(2):
                    request = self.rfile.readline(4096)
                    if not request:
                        return
                    index = int(re.search(rb"pkg_(\d+)_", request)[1])
                    self.server.seen.append(index)
                    while self.rfile.readline(4096).strip():
                        pass
                    data.extend(response(index))
                    if index in (9, 13):
                        break
                # One write leaves 62 bytes of the next header in a 30000-byte read.
                self.connection.sendall(data)
        except ConnectionError:
            return
        except TimeoutError:
            self.server.timeouts.append(True)


def port():
    # Keep both ports below 32768 for 3.7.5's signed port formatter.
    return random.randrange(15000, 30000)


def start_origin():
    for _ in range(50):
        try:
            return socketserver.ThreadingTCPServer(("127.0.0.1", port()), Origin)
        except OSError:
            continue
    raise RuntimeError("No free loopback port")


def exercise(client):
    codes = []
    with client.makefile("rb") as stream:
        for batch in (range(10), range(10, 14)):
            client.sendall(
                b"".join(
                    f"GET http://archive.test/ubuntu/pool/main/p/pkg/pkg_{i}_all.deb HTTP/1.1\r\n"
                    "Host: archive.test\r\nUser-Agent: Debian APT-HTTP/1.3\r\n\r\n".encode()
                    for i in batch
                )
            )
            for i in batch:
                status = stream.readline(4096)
                headers = {}
                while line := stream.readline(4096).strip():
                    key, value = line.split(b":", 1)
                    headers[key.lower()] = value
                length = int(headers[b"content-length"])
                assert 0 <= length <= 65536
                body = stream.read(length)
                if b" 200 " in status:
                    assert (
                        hashlib.sha256(body).digest()
                        == hashlib.sha256(payload(i)).digest()
                    )
                    codes.append(200)
                else:
                    assert b"503 Connection closed, check DlMaxRetries" in status, (
                        status
                    )
                    codes.append(503)
    return codes


def run(binary, baseline, root, origin):
    origin.seen, origin.timeouts = [], []
    origin.daemon_threads = True
    threading.Thread(target=origin.serve_forever, daemon=True).start()
    with socket.socket() as probe:
        listener = port()
        probe.bind(("127.0.0.1", listener))
    (root / "acng.conf").write_text(
        f"Port: {listener}\nBindAddress: 127.0.0.1\nSocketPath: {root}/sock\n"
        f"CacheDir: {root}/cache\nLogDir: {root}\nPidFile: {root}/pid\n"
        f"Remap-test: http://archive.test/ubuntu ; http://127.0.0.1:{origin.server_address[1]}/ubuntu\n"
    )
    proc = subprocess.Popen([binary, "-c", str(root), "ForeGround=1"])
    try:
        for _ in range(100):
            if proc.poll() is not None:
                raise RuntimeError("apt-cacher-ng exited during startup")
            if (root / "pid").exists():
                try:
                    client = socket.create_connection(("127.0.0.1", listener), 5)
                    break
                except ConnectionRefusedError:
                    pass
            time.sleep(0.05)
        else:
            raise TimeoutError("apt-cacher-ng startup")
        with client:
            codes = exercise(client)
        print("client", codes, "origin", origin.seen, "timeouts", len(origin.timeouts))
        assert not origin.timeouts
        if baseline:
            assert codes == [200] * 2 + [503] * 12
            assert max(origin.seen) < 10
        else:
            assert codes == [200] * 14
            assert origin.seen == list(range(14))
    finally:
        proc.terminate()
        try:
            proc.wait(5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        origin.shutdown()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary")
    parser.add_argument(
        "--baseline", action="store_true", help="require original failure"
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as folder, start_origin() as server:
        run(args.binary, args.baseline, Path(folder), server)
