"""Compare both field checks in the same installed dera-pq wheel."""

import argparse
from pathlib import Path
from unittest.mock import patch

from dera_pq import _scan

import prepare

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("method", choices=("python", "rust"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if _scan._count_rows is None:
        parser.error("Install the Rust wheel before comparing the two readers")
    counter = _scan._count_rows if args.method == "rust" else None
    with patch.object(_scan, "_count_rows", counter):
        prepare.run(["2024q1"], ["2024q1"], args.output, streaming=True)
