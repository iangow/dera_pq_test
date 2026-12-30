"""Compare an in-place field count with the package's temporary field."""

import argparse
import ctypes
import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import polars as pl
from dera_pq import _scan

import prepare


def build(folder):
    """Build only for the explicit comparison, outside the timed runs."""
    mac = sys.platform == "darwin"
    lib = folder / ("width.dylib" if mac else "width.so")
    subprocess.run(
        [
            "cc",
            "-O3",
            "-fPIC",
            "-dynamiclib" if mac else "-shared",
            Path(__file__).with_name("width.c"),
            "-o",
            lib,
        ],
        check=True,
    )
    return lib


def native_reader(lib):
    """Replace only the field-count check. Keep repairs and validation."""
    count = ctypes.CDLL(str(lib)).count_rows
    size = ctypes.c_size_t
    count.argtypes = (ctypes.c_char_p, size, size, ctypes.c_int)
    count.restype = size
    regular = _scan._polars_block

    def parse(data, names, columns):
        quote = _scan._quote_char(data)
        rows = count(data, len(data), len(names), quote is not None)
        if not rows or b"\0" in data:
            return regular(data, names, columns)
        # Polars needs one column to retain row counts for a projection
        # such as select(pl.len()).
        indices = None
        if columns is not None:
            indices = [names.index(c) for c in columns] or [0]
        frame = pl.read_csv(
            data,
            has_header=False,
            separator="\t",
            quote_char=quote,
            schema=dict.fromkeys(names, pl.String),
            columns=indices,
            empty_string_is_null=False,
            glob=False,
        )
        if frame.height != rows:
            raise ValueError("Unexpected number of SEC records")
        return frame.drop(frame.columns) if columns == [] else frame

    return parse


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("library", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with patch.object(_scan, "_polars_block", native_reader(args.library)):
        prepare.run(["2024q1"], ["2024q1"], args.output, streaming=True)
