"""Build only the DERA Parquet tables used by Tidy Finance."""

import argparse
import csv
from pathlib import Path

import dera_pq as dp

NOTE_TABLES = ["num_notes", "dim_notes", "txt_notes"]


def build(data_dir, *, sample=False, offline=False, all_tables=False):
    with open("sources.csv", newline="") as stream:
        rows = [
            row
            for row in csv.DictReader(stream)
            if not sample or row["period"] == "2024q1"
        ]
    periods = {}
    for dataset in ("dera", "dera_notes"):
        files = {
            row["period"]: row["file"]
            for row in rows
            if row["dataset"] == dataset
        }
        periods[dataset] = list(files)
        tables = (
            NOTE_TABLES if dataset == "dera_notes" and not all_tables else None
        )
        if offline:
            for name in files.values():
                dp.convert_dera_file(
                    dp.dera_cache_dir(dataset) / name,
                    data_dir=data_dir,
                    tables=tables,
                )
        else:
            dp.update_dera(
                files=files.values(), data_dir=data_dir, tables=tables
            )
    return periods["dera"], periods["dera_notes"]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", action="store_true", help="Only 2024 Q1")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Rebuild from cached ZIPs without contacting the SEC",
    )
    parser.add_argument("--data-dir", type=Path, default=Path("subset"))
    parser.add_argument(
        "--all-tables",
        action="store_true",
        help="Include the five unused notes tables for comparison",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="Also run Tidy Finance and write the final Parquet file",
    )
    args = parser.parse_args()
    quarters, notes = build(
        args.data_dir,
        sample=args.sample,
        offline=args.offline,
        all_tables=args.all_tables,
    )
    if args.output:
        from prepare import run

        run(quarters, notes, args.output, data_dir=args.data_dir)
