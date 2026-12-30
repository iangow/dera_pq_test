"""Sample client memory and working files during the 2024 Q1 HTTP replay."""

import argparse
import csv
import os
import sys
from collections import Counter
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

import dera_pq as dp
import psutil
from dera_pq.download import _SOURCES
from polars.testing import assert_frame_equal

from download_benchmark import PAIR, fetch_script, replay
from http_benchmark import reference, result, trial

INTERVAL = 0.02
OUTPUT = "financial_statements.parquet"


def client(method, folder, root, sources, script, conn):
    # The spawned client must inherit the replay URLs, including for HEAD.
    if not all(
        source.base.startswith(root + "/") for source in sources.values()
    ):
        raise ValueError("Expected only loopback sources")
    with patch.dict(_SOURCES, sources):
        _, seconds = trial(method, folder, root, script, validate=False)
        conn.send(seconds)


def disk(folder):
    usage = Counter()
    for base, _, names in os.walk(folder):
        for name in names:
            path = Path(base) / name
            try:
                stat = path.stat()
            except FileNotFoundError:
                continue  # a temporary member was removed during the sample
            if path == folder / OUTPUT:
                kind = "output"
            elif name.endswith((".zip", ".zip.part")):
                kind = "zips"
            elif name.endswith((".tsv", ".txt")):
                kind = "extracted"
            elif name.endswith(".parquet"):
                kind = "cache"
            else:
                kind = "other"
            usage[kind] += stat.st_size
            usage["allocated"] += stat.st_blocks * 512
            usage["logical"] += stat.st_size
    return usage


def rss(process):
    try:
        tree = [process, *process.children(recursive=True)]
    except psutil.NoSuchProcess:
        return 0
    total = 0
    for child in tree:
        try:
            total += child.memory_info().rss
        except psutil.NoSuchProcess:
            pass
    return total


def observe(method, folder, root, script):
    ctx = get_context("spawn")
    receiver, sender = ctx.Pipe(duplex=False)
    process = ctx.Process(
        target=client,
        args=(method, folder, root, dict(_SOURCES), script, sender),
    )
    # Resolve the input ZIPs before launching. Only the client and its
    # descendants use the empty folders, including for temporary data.
    with patch.dict(
        os.environ,
        RAW_DATA_DIR=str(folder),
        PYTHON_DOTENV_DISABLED="1",
        TMPDIR=str(folder),
        TEMP=str(folder),
        TMP=str(folder),
        POLARS_TEMP_DIR=str(folder),
        POLARS_MAX_THREADS="4",
        PYTHONDONTWRITEBYTECODE="1",
    ):
        process.start()
    sender.close()
    observed = psutil.Process(process.pid)
    peak_rss = peak_allocated = samples = 0
    peak = Counter()
    while process.is_alive():
        start = perf_counter()
        peak_rss = max(peak_rss, rss(observed))
        usage = disk(folder)
        if usage["logical"] > peak["logical"]:
            peak = usage
        peak_allocated = max(peak_allocated, usage["allocated"])
        samples += 1
        process.join(timeout=max(0, INTERVAL - (perf_counter() - start)))
    process.join()
    if process.exitcode:
        raise RuntimeError(f"{method} exited with {process.exitcode}")
    seconds = receiver.recv()
    receiver.close()
    end = disk(folder)
    if end["logical"] > peak["logical"]:
        peak = end
    return {
        "seconds": seconds,
        "samples": samples,
        "rss": peak_rss,
        "peak_disk": peak["logical"],
        "peak_allocated": max(peak_allocated, end["allocated"]),
        "peak_extracted": peak["extracted"],
        "peak_zips": peak["zips"],
        "peak_cache": peak["cache"],
        "peak_output": peak["output"],
        "peak_other": peak["other"],
        "end_disk": end["logical"],
        "end_allocated": end["allocated"],
        "end_zips": end["zips"],
        "end_cache": end["cache"],
        "end_output": end["output"],
        "end_other": end["other"],
    }


def run(reps):
    files = {d: dp.dera_cache_dir(d) / n for d, n in PAIR.items()}
    script = fetch_script()
    with TemporaryDirectory() as tmp:
        expected = reference(Path(tmp))
    rows = []
    with replay(files) as (root, requests):
        methods = ["tidy", "download", "ranges"]
        for i in range(reps):
            j = i % len(methods)
            for method in methods[j:] + methods[:j]:
                requests.clear()
                with TemporaryDirectory() as tmp:
                    folder = Path(tmp)
                    metrics = observe(method, folder, root, script)
                    assert_frame_equal(
                        result(folder / OUTPUT), expected, check_exact=True
                    )
                gets = sum(v == "GET" for v, _ in requests)
                if gets != (9 if method == "ranges" else 2):
                    raise ValueError(f"Unexpected transfers: {requests}")
                row = {
                    "trial": i + 1,
                    "method": method,
                    "received": sum(n for _, n in requests),
                    **metrics,
                }
                print(row, flush=True)
                rows.append(row)
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reps", type=int, default=3)
    args = parser.parse_args()
    if args.reps < 1:
        parser.error("--reps must be positive")
    if sys.platform not in ("darwin", "linux"):
        parser.error("The resource sampler requires macOS or Linux")
    data = run(args.reps)
    with open("resources.csv", "w", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=data[0], lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(data)
