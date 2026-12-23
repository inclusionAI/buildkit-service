"""Compare multipart upload-to-202 on two isolated, executor-free entry configurations."""

import argparse
import hashlib
import http.client
import json
import math
import os
import statistics
import tempfile
import time
import uuid
import zipfile
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit


def request(url, method, route, token, body=None, headers=None):
    target = urlsplit(url)
    if target.scheme not in {"http", "https"} or not target.hostname:
        raise ValueError("entry URL must include http(s) and a host")
    cls = (
        http.client.HTTPSConnection
        if target.scheme == "https"
        else http.client.HTTPConnection
    )
    connection = cls(target.hostname, target.port, timeout=120)
    try:
        connection.request(
            method,
            target.path.rstrip("/") + route,
            body,
            {"Authorization": "Bearer " + token, **(headers or {})},
        )
        result = connection.getresponse()
        payload = result.read(65537)
        if len(payload) > 65536:
            raise ValueError("unexpected response over 64 KiB")
        return result.status, json.loads(payload) if payload else {}
    finally:
        connection.close()


def make_body(work, payload_bytes, boundary):
    archive = work / "source.zip"
    chunk = os.urandom(min(65536, payload_bytes))
    with zipfile.ZipFile(archive, "w", zipfile.ZIP_STORED) as bundle:
        bundle.writestr("probe/Dockerfile", "FROM scratch\nCOPY data /data\n")
        with bundle.open("probe/data", "w") as target:
            remaining = payload_bytes
            while remaining:
                part = chunk[: min(remaining, len(chunk))]
                target.write(part)
                remaining -= len(part)
    body = work / "multipart.bin"
    digest = hashlib.sha256()
    with archive.open("rb") as source, body.open("wb") as target:
        for name, value in (
            ("image", "isolated.invalid/probe:upload"),
            ("image_type", "oci"),
            ("push", "false"),
            ("retry", "0"),
            ("timeout_seconds", "300"),
        ):
            target.write(
                f'--{boundary}\r\nContent-Disposition: form-data; name="{name}"\r\n\r\n{value}\r\n'.encode()
            )
        target.write(
            f'--{boundary}\r\nContent-Disposition: form-data; name="file"; filename="source.zip"\r\nContent-Type: application/zip\r\n\r\n'.encode()
        )
        while block := source.read(65536):
            target.write(block)
            digest.update(block)
        target.write(f"\r\n--{boundary}--\r\n".encode())
    return body, archive.stat().st_size, digest.hexdigest()


def measure(url, token, body, headers, size, requests, workers):
    def submit(_):
        start = time.perf_counter()
        try:
            with body.open("rb") as stream:
                status, receipt = request(
                    url, "POST", "/v1/builds", token, stream, headers
                )
            return (
                status,
                receipt.get("id") if status == 202 else None,
                time.perf_counter() - start,
            )
        except (OSError, ValueError, http.client.HTTPException) as exc:
            return type(exc).__name__, None, time.perf_counter() - start

    with ThreadPoolExecutor(workers) as pool:
        start = time.perf_counter()
        rows = list(pool.map(submit, range(requests)))
        elapsed = time.perf_counter() - start
    accepted = [
        (build_id, dt) for status, build_id, dt in rows if status == 202 and build_id
    ]
    ids = [item[0] for item in accepted]
    times = sorted(item[1] for item in accepted)
    if len(ids) != len(set(ids)):
        raise RuntimeError("duplicate build ID")
    return dict(
        accepted=len(ids),
        status_counts=dict(Counter(str(row[0]) for row in rows)),
        wall_seconds=round(elapsed, 4),
        mib_per_second=round(len(ids) * size / (1 << 20) / elapsed, 3),
        p95_ms=round(times[math.ceil(0.95 * len(times)) - 1] * 1000, 2)
        if times
        else None,
        ids=ids,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--single", required=True)
    parser.add_argument("--dual", required=True)
    parser.add_argument("--mib", type=int, default=4)
    parser.add_argument("--requests", type=int, default=12)
    parser.add_argument("--concurrency", type=int, default=4)
    parser.add_argument("--rounds", type=int, default=2)
    args = parser.parse_args()
    if min(args.mib, args.requests, args.concurrency, args.rounds) < 1:
        parser.error("probe counts must be positive")
    token = os.environ["UPLOAD_PROBE_TOKEN"]
    urls = {"single": args.single, "dual": args.dual}
    boundary = uuid.uuid4().hex
    with tempfile.TemporaryDirectory() as tmp:
        body, size, sha = make_body(Path(tmp), args.mib << 20, boundary)
        headers = {
            "Content-Type": "multipart/form-data; boundary=" + boundary,
            "Content-Length": str(body.stat().st_size),
        }
        runs = []
        for idx in range(args.rounds):
            order = ("single", "dual") if idx % 2 == 0 else ("dual", "single")
            for arm in order:
                row = measure(
                    urls[arm],
                    token,
                    body,
                    headers,
                    size,
                    args.requests,
                    args.concurrency,
                )
                row.update(arm=arm, round=idx + 1)
                runs.append(row)
        # Read each accepted ID on the other entry and cancel it outside the timed window.
        for row in runs:
            peer = urls["dual" if row["arm"] == "single" else "single"]
            row["peer_checked"] = 0
            for build_id in row["ids"]:
                status, view = request(peer, "GET", "/v1/builds/" + build_id, token)
                if (
                    status == 200
                    and view.get("id") == build_id
                    and view.get("status") == "queued"
                ):
                    code, view = request(
                        peer, "DELETE", "/v1/builds/" + build_id, token
                    )
                    if code == 202 and view.get("status") == "canceled":
                        row["peer_checked"] += 1
        medians = {
            arm: statistics.median(r["mib_per_second"] for r in runs if r["arm"] == arm)
            for arm in urls
        }
        complete = all(
            r["accepted"] == r["peer_checked"] == args.requests for r in runs
        )
        print(
            json.dumps(
                dict(
                    zip_bytes=size,
                    sha256=sha,
                    concurrency=args.concurrency,
                    requests_per_round=args.requests,
                    runs=runs,
                    complete=complete,
                    median_mib_per_second=medians,
                ),
                indent=2,
            )
        )
        return 0 if complete else 1


if __name__ == "__main__":
    raise SystemExit(main())
