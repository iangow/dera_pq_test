"""Compare HTTP to final Parquet for the two 2024 Q1 ZIPs on loopback."""

import argparse
import csv
import os
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter
from unittest.mock import patch

import dera_pq as dp
import polars as pl
from polars.testing import assert_frame_equal

from benchmark import inputs, measure, tidy_command
from download_benchmark import PAIR, fetch_script, package, replay, tidy


def result(path):
    return pl.read_parquet(path).sort("cik", "fyear")


def reference(folder):
    inputs(folder, from_zips=True)
    output = folder / "reference.parquet"
    measure(
        [
            *tidy_command(folder / "dera", folder / "dera_notes"),
            "--cache",
            folder / "cache",
            "--output",
            output,
        ]
    )
    expected = result(output)
    if expected.n_unique(["cik", "fyear"]) != expected.height:
        raise ValueError("Duplicate firm-year in reference")
    checked = folder / "checked.parquet"
    measure(["prepare.py", "--sample", "--streaming", "--output", checked])
    assert_frame_equal(result(checked), expected, check_exact=True)
    return expected


def trial(method, folder, root, script, validate):
    output = folder / "financial_statements.parquet"
    options = [] if validate else ["--no-validate"]
    start = perf_counter()
    if method == "tidy":
        tidy(folder, root, script)
        cmd = [
            *tidy_command(folder / "statements", folder / "notes"),
            "--cache",
            folder / "cache",
        ]
    elif method == "download":
        package(target=True, check=True)
        cmd = ["prepare.py", "--sample", "--streaming", *options]
    else:
        cmd = ["range_scan.py", root, *options]
    measure([*cmd, "--output", output])
    return output, round(perf_counter() - start, 3)


def run(reps, validate):
    files = {d: dp.dera_cache_dir(d) / n for d, n in PAIR.items()}
    total = sum(p.stat().st_size for p in files.values())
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
                with (
                    TemporaryDirectory() as tmp,
                    patch.dict(
                        os.environ,
                        RAW_DATA_DIR=tmp,
                        PYTHON_DOTENV_DISABLED="1",
                    ),
                ):
                    output, seconds = trial(
                        method, Path(tmp), root, script, validate
                    )
                    assert_frame_equal(
                        result(output), expected, check_exact=True
                    )
                    if method == "ranges" and list(Path(tmp).rglob("*.zip")):
                        raise ValueError("Unexpected ZIP cache")
                heads = sum(verb == "HEAD" for verb, _ in requests)
                gets = len(requests) - heads
                received = sum(n for _, n in requests)
                if (heads, gets) != {
                    "tidy": (0, 2),
                    "download": (2, 2),
                    "ranges": (0, 9),
                }[method]:
                    raise ValueError(f"Unexpected requests: {requests}")
                if not (
                    0 < received < total
                    if method == "ranges"
                    else received == total
                ):
                    raise ValueError(f"Unexpected size: {received}")
                rows.append(
                    {
                        "trial": i + 1,
                        "method": method,
                        "seconds": seconds,
                        "heads": heads,
                        "gets": gets,
                        "received": received,
                    }
                )
                print(i + 1, method, seconds, received, flush=True)
    print(
        f"All {len(rows)} results matched {expected.height:,} rows "
        f"and {expected.width} columns"
    )
    return rows


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reps", type=int, default=3)
    parser.add_argument(
        "--validate",
        action="store_true",
        help="Repeat the streaming checks inside each timed run",
    )
    args = parser.parse_args()
    if args.reps < 1:
        parser.error("--reps must be positive")
    rows = run(args.reps, args.validate)
    report = (
        "http_checked_timings.csv" if args.validate else "http_timings.csv"
    )
    with open(report, "w", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=rows[0], lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(rows)
    for method in dict.fromkeys(r["method"] for r in rows):
        print(
            method, median(r["seconds"] for r in rows if r["method"] == method)
        )
