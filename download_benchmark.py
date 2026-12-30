"""Time the two 2024 Q1 ZIP downloaders against a local HTTP server."""

import argparse
import csv
import hashlib
import os
import re
import subprocess
import threading
from contextlib import contextmanager
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch
from urllib.parse import urlsplit

import dera_pq as dp
import httpx
from dera_pq import _http
from dera_pq._cache import read_dcf, write_dcf
from dera_pq.download import _SOURCES

from bench_metrics import diagnostics
from fetch import FILES

PAIR = {"dera": "2024q1.zip", "dera_notes": "2024q1_notes.zip"}
AGENT = "Local fixture bench@example.org"


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


@contextmanager
def replay(inputs, *, files=None):
    # Expose only the listed ZIPs, including single byte ranges.
    if files is None:
        files = {(d, name): inputs[d] for d, name in PAIR.items()}
    urls = {
        urlsplit(_SOURCES[d].base).path + name: path
        for (d, name), path in files.items()
    }
    requests = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_):
            pass

        def do_HEAD(self):
            self.serve(False)

        def do_GET(self):
            self.serve(True)

        def serve(self, body):
            if self.path not in urls:
                return self.send_error(404)
            path = urls[self.path]
            size = path.stat().st_size
            modified = read_dcf(path)["Last-Modified"]
            value = self.headers.get("Range")
            if self.headers.get("If-Range", modified) != modified:
                value = None
            start, end = 0, size - 1
            if value:
                match = re.fullmatch(r"bytes=(\d*)-(\d*)", value)
                if not match or not any(match.groups()):
                    return self.send_error(416)
                if match[1]:
                    start = int(match[1])
                    if match[2]:
                        end = min(end, int(match[2]))
                else:
                    start = max(0, size - int(match[2]))
                if start > end:
                    return self.send_error(416)
            length = end - start + 1
            requests.append((self.command, length if body else 0))
            self.send_response(206 if value else 200)
            if value:
                self.send_header(
                    "Content-Range", f"bytes {start}-{end}/{size}"
                )
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("Last-Modified", modified)
            self.send_header("Content-Length", str(length))
            self.end_headers()
            if body:
                with path.open("rb") as src:
                    self.connection.sendfile(src, offset=start, count=length)

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        root = f"http://127.0.0.1:{server.server_port}"
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        sources = {
            d: replace(src, base=root + urlsplit(src.base).path)
            for d, src in _SOURCES.items()
        }
        try:
            with (
                patch.dict(_SOURCES, sources),
                patch.dict(
                    os.environ,
                    {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"},
                ),
            ):
                yield root, requests
        finally:
            server.shutdown()
            thread.join()


def fetch_script():
    path = Path("upstream/download_sec_files.sh")
    if digest(path) != FILES[path.name]:
        raise ValueError("Unexpected Tidy Finance script")
    # Keep the pinned fetch function. Replace the full-sample loop with
    # two calls. Bash's time keyword measures the original commands.
    prelude, marker, _ = path.read_text().partition("\nfailed=0\n")
    if not marker:
        raise ValueError("Missing Tidy Finance loop")
    return (
        prelude
        + r"""
failed=0
curl() { local TIMEFORMAT='transfer %R'; time command curl "$@"; }
unzip() { local TIMEFORMAT='validation %R'; time command unzip "$@"; }
sleep() { local TIMEFORMAT='delay %R'; time command sleep "$@"; }
TIMEFORMAT='total %R'
time {
    fetch "$STATEMENTS/2024q1.zip" "$TARGET/statements/2024q1.zip"
    fetch "$NOTES/2024q1_notes.zip" "$TARGET/notes/2024q1_notes.zip"
}
exit "$failed"
"""
    )


def tidy(target, root, script):
    result = subprocess.run(
        ["bash", "-c", script, "benchmark", str(target)],
        env=dict(
            os.environ,
            SEC_URL=root + "/files",
            SEC_USER_AGENT=AGENT,
            LC_ALL="C",
        ),
        text=True,
        capture_output=True,
        check=True,
    )
    times = {k: 0.0 for k in ("total", "transfer", "validation", "delay")}
    for line in result.stderr.splitlines():
        key, value = line.split()
        times[key] += float(value)
    return times


def package(target, check):
    times = {"transfer": 0.0, "validation": 0.0, "delay": 0.0}
    pace = _http._pace
    verify = _http.valid_zip
    transfer = _http.transfer

    def delay(request):
        # Only the URL passed to the pacing hook uses the SEC hostname.
        start = perf_counter()
        pace(httpx.Request(request.method, "https://www.sec.gov/"))
        times["delay"] += perf_counter() - start

    def validate(*args, **kwargs):
        start = perf_counter()
        result = verify(*args, **kwargs)
        times["validation"] += perf_counter() - start
        return result

    def receive(*args, **kwargs):
        start = perf_counter()
        previous = times["delay"] + times["validation"]
        result = transfer(*args, **kwargs)
        times["transfer"] += (
            perf_counter()
            - start
            - (times["delay"] + times["validation"] - previous)
        )
        return result

    with (
        patch.object(_http, "_pace", delay),
        patch.object(_http, "valid_zip", validate),
        patch("dera_pq.download.valid_zip", validate),
        patch("dera_pq.download.transfer", receive),
    ):
        start = perf_counter()
        for name in PAIR.values():
            dp.download_dera_file(
                name,
                cache=target,
                quiet=True,
                user_agent=AGENT,
                check_revision=check,
            )
        times["total"] = perf_counter() - start
    return times


def seed_partial(path, directory, dataset, method):
    """Reproduce a previous transfer stopped exactly halfway through."""
    size = path.stat().st_size
    offset = size // 2
    partial = directory / (path.name + ".part")
    with path.open("rb") as src, partial.open("wb") as dst:
        remaining = offset
        while remaining:
            data = src.read(min(remaining, 4 << 20))
            if not data:
                raise EOFError(path)
            dst.write(data)
            remaining -= len(data)
    if method == "dera_pq":
        write_dcf(
            partial,
            {
                "URL": _SOURCES[dataset].base + path.name,
                "Last-Modified": read_dcf(path)["Last-Modified"],
                "Total": str(size),
            },
        )
    return offset


def check_requests(requests, method, case, expected):
    received = sum(n for _, n in requests)
    heads = sum(verb == "HEAD" for verb, _ in requests)
    gets = len(requests) - heads
    cached = case.startswith("cached")
    check = method == "dera_pq" and case != "cached_unchecked"
    if (heads, gets, received) != (
        2 if check else 0,
        0 if cached else 2,
        0 if cached else expected,
    ):
        raise ValueError(f"Unexpected requests: {requests}")
    return {"heads": heads, "gets": gets, "received": received}


def trial_runs(trial, method, inputs, hashes, script, root, requests, resume):
    with TemporaryDirectory() as tmp:
        target = Path(tmp)
        if method == "tidy":
            dirs = {
                "dera": target / "statements",
                "dera_notes": target / "notes",
            }
        else:
            dirs = dict.fromkeys(PAIR, target)
        expected = 0
        for d, path in inputs.items():
            dirs[d].mkdir(exist_ok=True)
            expected += path.stat().st_size
            if resume:
                expected -= seed_partial(path, dirs[d], d, method)
        cases = ["resume"] if resume else ["first", "cached"]
        if method == "dera_pq" and not resume:
            cases.append("cached_unchecked")
        for case in cases:
            requests.clear()
            with diagnostics(include_thread=True) as metrics:
                if method == "tidy":
                    times = tidy(target, root, script)
                else:
                    times = package(target, case != "cached_unchecked")
            network = check_requests(requests, method, case, expected)
            for d, name in PAIR.items():
                if digest(dirs[d] / name) != hashes[d]:
                    raise ValueError(f"ZIP contents changed: {name}")
            print(trial, method, case, times["total"], flush=True)
            yield dict(
                trial=trial,
                method=method,
                case=case,
                **network,
                **metrics,
                **{
                    k: round(times[k], 5)
                    for k in ("total", "transfer", "validation", "delay")
                },
            )


def run(reps):
    inputs = {d: dp.dera_cache_dir(d) / n for d, n in PAIR.items()}
    hashes = {d: digest(p) for d, p in inputs.items()}
    script = fetch_script()
    rows = []
    with replay(inputs) as (root, requests):
        for trial in range(1, reps + 1):
            methods = ["tidy", "dera_pq"]
            if trial % 2 == 0:
                methods.reverse()
            for method in methods:
                for resume in (False, True):
                    rows.extend(
                        trial_runs(
                            trial,
                            method,
                            inputs,
                            hashes,
                            script,
                            root,
                            requests,
                            resume,
                        )
                    )
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reps", type=int, default=3)
    args = parser.parse_args()
    if args.reps < 1:
        parser.error("--reps must be positive")
    rows = run(args.reps)
    with open("download_timings.csv", "w", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=rows[0], lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(rows)
    for key in dict.fromkeys((r["method"], r["case"]) for r in rows):
        print(
            *key,
            median(
                r["total"] for r in rows if (r["method"], r["case"]) == key
            ),
        )
