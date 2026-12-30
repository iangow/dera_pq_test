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
    root, reps, from_zips, direct, streaming=False, zip_to_final=False
):
    inputs(root, from_zips or direct or streaming or zip_to_final)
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
        if zip_to_final:
            # The first checked run must match the reference before we
            # skip validation. Six trials cover all six execution orders.
            stream = ["prepare.py", "--sample", "--streaming"]
            methods[1:] = [
                ("stream", stream),
                ("unchecked", [*stream, "--no-validate"]),
            ]
            if (i // 3) % 2:
                methods[1:] = reversed(methods[1:])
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
            print(name, seconds, rss, flush=True)
            results.append((i + 1, name, seconds, rss))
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
        help="Compare Tidy Finance and both ZIP streaming validation settings",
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
        )
    report = "zip_timings.csv" if args.from_zips else "timings.csv"
    if args.direct:
        report = "direct_timings.csv"
    if args.streaming:
        report = "streaming_timings.csv"
    if args.zip_to_final:
        report = "zip_to_final_timings.csv"
    with open(report, "w", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["trial", "method", "seconds", "peak_mib"])
        writer.writerows(results)
    for method in dict.fromkeys(row[1] for row in results):
        times, peaks = zip(*[row[2:] for row in results if row[1] == method])
        print(
            f"{method}: {median(times):.3f} seconds, {median(peaks):.1f} MiB"
        )
