"""Benchmark-only alternatives to prepare.py --sample --streaming."""

import argparse
from functools import partial
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pyarrow as pa
from dera_pq._scan import arrow_batches, check_header, member_name

import prepare


def arrow_source(archive, table, names, *, validate):
    """Single-use Polars scan of an Arrow reader for a regular SEC file."""
    inner = member_name(archive, table)

    # Advance Arrow's CSV reader from Python. Passing it directly stalled
    # on a large member when Arrow tried to read from Python.
    def batches():
        with archive.open(inner) as raw:
            check_header(raw.readline(), names, inner)
            with arrow_batches(raw, names, True) as reader:
                yield from reader

    schema = pa.schema([(name, pa.string()) for name in names])
    reader = pa.RecordBatchReader.from_batches(schema, batches())
    return pl.scan_arrow_c_stream(reader)


def run(method, output):
    # Only the input source or the point of collection changes.
    if method == "arrow":
        variant = patch("dera_pq.zip.stream_tokens", arrow_source)
    else:
        twice = partial(prepare.notes_and_cover, single_pass=False)
        variant = patch.object(prepare, "notes_and_cover", twice)
    with variant:
        prepare.run(["2024q1"], ["2024q1"], output, streaming=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("method", choices=("arrow", "twice"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    run(args.method, args.output)
