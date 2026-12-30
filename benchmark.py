"""Compare complete 2024 Q1 runs using matching SEC revisions."""

import argparse
import csv
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from statistics import median
from time import perf_counter

import dera_pq as dp
import polars as pl
from polars.testing import assert_frame_equal

from bench_metrics import diagnostics


def inputs(root, from_zips):
    for dataset in ("dera", "dera_notes"):
        name = (
            "2024q1" + ("_notes" if dataset == "dera_notes" else "") + ".zip"
        )
        zips = dp.cached_dera(dataset).filter(file=name)
        if zips.height != 1:
            raise ValueError(f"Need the cached ZIP for {name}")
        revision = zips["last_modified_utc"].item()
        if not from_zips:
            pq = dp.local_dera_periods(dataset).filter(
                file=name, complete=True
            )
            if (
                pq.height != 1
                or not revision
                or revision != pq["last_modified_utc"].item()
            ):
                raise ValueError(
                    f"Missing or different Parquet revision for {name}"
                )
        print(name, revision)
        folder = root / dataset
        folder.mkdir()
        (folder / name).symlink_to(
            (dp.dera_cache_dir(dataset) / name).resolve()
        )


def measure(cmd):
    start = perf_counter()
    with subprocess.Popen(
        [sys.executable, "-B", *cmd],
        env=dict(os.environ, POLARS_MAX_THREADS="4"),
    ) as proc:
        _, status, usage = os.wait4(proc.pid, 0)
        proc.returncode = os.waitstatus_to_exitcode(status)
        if proc.returncode:
            raise subprocess.CalledProcessError(proc.returncode, cmd)
    seconds = perf_counter() - start
    mib = usage.ru_maxrss / (2**20 if sys.platform == "darwin" else 1024)
    return round(seconds, 3), round(mib, 1)


def tidy_command(statements, notes):
    return [
        "upstream/prepare_sec_financials.py",
        "--zips",
        statements,
        "--notes-zips",
        notes,
        "--tickers",
        "company_tickers_exchange.json",
        "--note-values",
        "upstream/note_values.csv",
    ]


def compare(
    root,
    reps,
    from_zips,
    direct,
    streaming=False,
    zip_to_final=False,
    width=False,
    rust=False,
):
    from dera_pq import _scan

    if rust and _scan._count_rows is None:
        raise RuntimeError("Install the Rust wheel before running --rust")
    if width and _scan._count_rows is not None:
        raise RuntimeError("The earlier C comparison requires the pure wheel")
    inputs(
        root, any((from_zips, direct, streaming, zip_to_final, width, rust))
    )
    if width:
        from benchmark_width import build

        library = build(root)
    original = tidy_command(root / "dera", root / "dera_notes")
    warm = original + ["--cache", root / "warm"]
    # Populate the task-specific cache and fix a reference for all trials.
    reference = root / "reference.parquet"
    subprocess.run(
        [sys.executable, "-B", *warm, "--output", reference],
        env=dict(os.environ, POLARS_MAX_THREADS="4"),
        check=True,
    )
    expected = pl.read_parquet(reference).sort("cik", "fyear")
    if expected.n_unique(["cik", "fyear"]) != expected.height:
        raise ValueError("Duplicate firm-year in reference")
    results = []
    for i in range(reps):
        methods = [
            ("zip", original + ["--cache", root / f"empty-{i}"]),
            ("parquet", ["prepare.py", "--sample"]),
            ("cached", warm),
        ]
        if width:
            methods = [
                ("stream", ["prepare.py", "--sample", "--streaming"]),
                ("native", ["benchmark_width.py", library]),
            ]
        elif rust:
            methods = [
                ("python", ["benchmark_rust.py", "python"]),
                ("rust", ["benchmark_rust.py", "rust"]),
            ]
        elif zip_to_final:
            # Alternate which method goes first in each pair.
            methods[1:] = [
                ("stream", ["prepare.py", "--sample", "--streaming"])
            ]
        elif streaming:
            methods[1:] = [
                ("direct", ["prepare.py", "--sample", "--from-zips"]),
                ("stream", ["prepare.py", "--sample", "--streaming"]),
                ("twice", ["benchmark_scan.py", "twice"]),
                ("arrow", ["benchmark_scan.py", "arrow"]),
            ]
        elif direct:
            methods[1:] = [
                ("direct", ["prepare.py", "--sample", "--from-zips"]),
            ]
        elif from_zips:
            build = ["subset.py", "--sample", "--offline", "--data-dir"]
            methods[1:] = [
                ("subset", [*build, root / f"subset-{i}"]),
                ("all", [*build, root / f"all-{i}", "--all-tables"]),
            ]
        j = i % len(methods)
        for name, cmd in methods[j:] + methods[:j]:
            output = root / f"{name}-{i}.parquet"
            with diagnostics() as metrics:
                seconds, rss = measure([*cmd, "--output", output])
            if name == "zip":
                size = sum(
                    f.stat().st_size
                    for f in (root / f"empty-{i}").glob("*.parquet")
                )
                print(f"Tidy Finance cache: {size / 2**20:.1f} MiB")
            if name in ("subset", "all"):
                folder = root / f"{name}-{i}"
                size = sum(
                    f.stat().st_size for f in folder.glob("*/*.parquet")
                )
                count = len(list(folder.glob("*/*.parquet")))
                if count != (7 if name == "subset" else 12):
                    raise ValueError(f"Unexpected table count: {count}")
                print(f"{name} wrote {count} tables, {size / 2**20:.1f} MiB")
            actual = pl.read_parquet(output).sort("cik", "fyear")
            assert_frame_equal(actual, expected, check_exact=True)
            print(name, seconds, rss, metrics, flush=True)
            results.append(
                dict(
                    trial=i + 1,
                    method=name,
                    seconds=seconds,
                    peak_mib=rss,
                    **metrics,
                )
            )
    print(
        f"Exact matches for all {expected.height:,} rows and "
        f"{expected.width} columns"
    )
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--reps", type=int, default=3)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--direct",
        action="store_true",
        help="Compare direct Polars ZIP scans with Tidy Finance",
    )
    mode.add_argument(
        "--from-zips",
        action="store_true",
        help="Start every method with the same two local ZIPs",
    )
    mode.add_argument(
        "--streaming",
        action="store_true",
        help="Compare single and repeated scans, extraction and Tidy Finance",
    )
    mode.add_argument(
        "--zip-to-final",
        action="store_true",
        help="Compare Tidy Finance and streaming from the same cached ZIPs",
    )
    mode.add_argument(
        "--width",
        action="store_true",
        help="Compare two field-count checks on local ZIPs (requires cc)",
    )
    mode.add_argument(
        "--rust",
        action="store_true",
        help="Compare the Rust wheel with its Python fallback on local ZIPs",
    )
    args = parser.parse_args()
    if args.reps < 1:
        parser.error("--reps must be positive")
    with tempfile.TemporaryDirectory() as tmp:
        results = compare(
            Path(tmp),
            args.reps,
            args.from_zips,
            args.direct,
            args.streaming,
            args.zip_to_final,
            args.width,
            args.rust,
        )
    report = "zip_timings.csv" if args.from_zips else "timings.csv"
    if args.direct:
        report = "direct_timings.csv"
    if args.streaming:
        report = "streaming_timings.csv"
    if args.zip_to_final:
        report = "zip_to_final_timings.csv"
    if args.width:
        report = "width_timings.csv"
    if args.rust:
        report = "rust_timings.csv"
    with open(report, "w", newline="") as stream:
        writer = csv.DictWriter(
            stream, fieldnames=results[0], lineterminator="\n"
        )
        writer.writeheader()
        writer.writerows(results)
    for method in dict.fromkeys(row["method"] for row in results):
        rows = [r for r in results if r["method"] == method]
        elapsed = median(r["seconds"] for r in rows)
        cpu = median(r["cpu_seconds"] for r in rows)
        peak = median(r["peak_mib"] for r in rows)
        print(
            f"{method}: {elapsed:.3f} s wall, {cpu:.3f} s CPU, {peak:.1f} MiB"
        )
