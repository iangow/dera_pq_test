"""Build the complete sample from local ZIPs, live ranges or a local replay."""

import argparse
import csv
import os
import subprocess
import sys
from bisect import bisect_left
from contextlib import nullcontext
from pathlib import Path
from time import perf_counter
from zipfile import ZipFile

import polars as pl
from polars.testing import assert_frame_equal

from bench_metrics import diagnostics
from benchmark import tidy_command
from prepare import NOTES, QUARTERS
from validate import validate

OUTPUT = "financial_statements.parquet"


def manifest():
    with open("sources.csv", newline="") as stream:
        sources = list(csv.DictReader(stream))
    names = [f"{p}.zip" for p in QUARTERS]
    names += [f"{p}_notes.zip" for p in NOTES]
    if [row["file"] for row in sources] != names:
        raise ValueError("Unexpected source list or order")
    return sources


def individual(folder, root, batches):
    import range_scan

    expected = {row["file"]: row["last_modified_utc"] for row in manifest()}
    with (folder / "individual_downloads.csv").open("x", newline="") as stream:
        writer = None

        def record(row):
            nonlocal writer
            row["finished_s"] = round(
                perf_counter() - float(os.environ["DERA_BENCH_START"]), 3
            )
            if writer is None:
                writer = csv.DictWriter(
                    stream, fieldnames=row, lineterminator="\n"
                )
                writer.writeheader()
            writer.writerow(row)
            stream.flush()
            print(row, flush=True)

        range_scan.run(
            root,
            folder / "client" / OUTPUT,
            manifest=expected,
            record=record,
            batches=batches,
        )


def inputs(raw):
    from dera_pq._cache import read_dcf

    expected = manifest()
    by_name = {row["file"] for row in expected}
    found = {
        p.name for d in ("dera", "dera_notes") for p in (raw / d).glob("*.zip")
    }
    if by_name != found:
        raise ValueError(
            f"Expected exactly the manifest ZIPs: {by_name ^ found}"
        )
    total = expanded = 0
    for row in expected:
        path = raw / row["dataset"] / row["file"]
        if read_dcf(path).get("Last-Modified-UTC") != row["last_modified_utc"]:
            raise ValueError(f"Different revision of {path.name}")
        total += path.stat().st_size
        with ZipFile(path) as archive:
            expanded += sum(f.file_size for f in archive.infolist())
    return total, expanded


def monitor(cmd, folder):
    import psutil

    from profile_http import disk, rss

    env = dict(
        os.environ,
        TMPDIR=str(folder),
        TEMP=str(folder),
        TMP=str(folder),
        POLARS_TEMP_DIR=str(folder),
        POLARS_MAX_THREADS="4",
        PYTHONDONTWRITEBYTECODE="1",
    )
    start = perf_counter()
    env["DERA_BENCH_START"] = str(start)
    trace = []
    samples = peak_rss = peak_allocated = 0
    peak = disk(folder)
    with subprocess.Popen([sys.executable, "-B", "-u", *cmd], env=env) as proc:
        process = psutil.Process(proc.pid)
        last = start
        while proc.poll() is None:
            now = perf_counter()
            current = rss(process)
            peak_rss = max(peak_rss, current)
            usage = disk(folder)
            trace.append((round(now - start, 3), current, usage["logical"]))
            samples += 1
            peak_allocated = max(peak_allocated, usage["allocated"])
            if usage["logical"] > peak["logical"]:
                peak = usage
            if now - last >= 30:
                print(
                    "Progress",
                    int(now - start),
                    "seconds, peak RSS",
                    round(peak_rss / 2**20),
                    "MiB, disk",
                    round(usage["logical"] / 2**20),
                    "MiB",
                    flush=True,
                )
                last = now
            try:
                proc.wait(timeout=max(0, 0.05 - (perf_counter() - now)))
            except subprocess.TimeoutExpired:
                pass
        if proc.returncode:
            raise subprocess.CalledProcessError(proc.returncode, cmd)
    elapsed = round(perf_counter() - start, 3)
    with (folder.parent / "profile.csv").open("x", newline="") as f:
        writer = csv.writer(f, lineterminator="\n")
        writer.writerow(["seconds", "rss", "disk"])
        writer.writerows(trace)
    end = disk(folder)
    if end["logical"] > peak["logical"]:
        peak = end
    return {
        "seconds": elapsed,
        "samples": samples,
        "rss": peak_rss,
        "peak_disk": peak["logical"],
        "peak_allocated": max(peak_allocated, end["allocated"]),
        "peak_extracted": peak["extracted"],
        "peak_cache": peak["cache"],
        "end_disk": end["logical"],
        "end_allocated": end["allocated"],
        "end_cache": end["cache"],
        "output": end["output"],
    }


def memory_by_source(folder, logs, elapsed):
    # Each interval ends when the scanner reports a completed ZIP. It can
    # include bookkeeping for the preceding ZIP and memory retained earlier.
    ends = [float(row["finished_s"]) for row in logs] + [elapsed]
    names = [row["file"] for row in logs] + ["Final calculations"]
    peaks = [0] * len(ends)
    with (folder / "profile.csv").open(newline="") as stream:
        for sample in csv.DictReader(stream):
            index = bisect_left(ends, float(sample["seconds"]))
            peaks[index] = max(peaks[index], int(sample["rss"]))
    with (folder / "memory_by_source.csv").open("x", newline="") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(["interval", "end_s", "peak_rss_bytes"])
        writer.writerows(zip(names, ends, peaks, strict=True))


def run(folder, raw, reference, replay_root=None, batches=3):
    from download_benchmark import replay

    folder = folder.resolve()
    client = folder / "client"
    client.mkdir(parents=True, exist_ok=False)
    server = nullcontext((None, None))
    if raw:
        raw = raw.resolve()
        size, expanded = inputs(raw)
        method = "tidy"
        cmd = [
            *tidy_command(raw / "dera", raw / "dera_notes"),
            "--cache",
            client / "cache",
            "--output",
            client / OUTPUT,
        ]
    else:
        method = "ranges"
        size = expanded = 0
        cmd = [
            Path(__file__).resolve(),
            "--worker",
            folder,
            "--batches",
            str(batches),
        ]
        if replay_root:
            method = "replay"
            inputs(replay_root)
            files = {
                (r["dataset"], r["file"]): replay_root
                / r["dataset"]
                / r["file"]
                for r in manifest()
            }
            server = replay(None, files=files)
    with server as (root, requests):
        if root:
            cmd.extend(["--root", root])
        with diagnostics() as counters:
            metrics = monitor(cmd, client)
        metrics.update(counters)
    received = size
    if not raw:
        with (folder / "individual_downloads.csv").open(newline="") as f:
            logs = list(csv.DictReader(f))
        assert [r["file"] for r in logs] == [r["file"] for r in manifest()]
        assert sum(len(r["members"].split()) for r in logs) == 451
        received = sum(int(r["received"]) for r in logs)
        memory_by_source(folder, logs, metrics["seconds"])
        if requests is not None:
            assert received == sum(n for _, n in requests)
            assert len(requests) == sum(int(r["requests"]) for r in logs)
    row = {
        "method": method,
        "batches": "" if raw else batches,
        "archive_bytes": size,
        "expanded_bytes": expanded,
        "received": received,
        **metrics,
    }
    print(row, flush=True)
    with (folder / "measurements.csv").open("x", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=row, lineterminator="\n")
        writer.writeheader()
        writer.writerow(row)
    frame = pl.read_parquet(client / OUTPUT)
    validate(frame)
    if reference:
        keys = ["cik", "fyear"]
        assert_frame_equal(
            frame.sort(keys),
            pl.read_parquet(reference).sort(keys),
            check_exact=True,
        )
        print("Exact match on all 46 columns", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--live",
        action="store_true",
        help="Stream the 130 SEC archives via individual table requests",
    )
    mode.add_argument(
        "--tidy",
        type=Path,
        metavar="ZIP_ROOT",
        help="Use Tidy Finance with the complete local ZIP cache",
    )
    mode.add_argument(
        "--replay",
        type=Path,
        metavar="ZIP_ROOT",
        help="Replay individual table requests from local ZIPs on loopback",
    )
    parser.add_argument(
        "--batches",
        type=int,
        choices=(1, 2, 3),
        default=3,
        help="Number of company groups for individual tables (default 3)",
    )
    parser.add_argument("--root", help=argparse.SUPPRESS)
    mode.add_argument("--worker", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--out", type=Path, help="Fresh run directory")
    parser.add_argument(
        "--reference", type=Path, help="Compare with this final Parquet file"
    )
    args = parser.parse_args()
    if args.worker:
        individual(args.worker, args.root, args.batches)
    elif not args.out:
        parser.error("Supply --out")
    else:
        run(args.out, args.tidy, args.reference, args.replay, args.batches)
