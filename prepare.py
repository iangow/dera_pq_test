"""Run the pinned Tidy Finance pipeline on local DERA Parquet or ZIP files."""

import argparse
import sys
from functools import partial
from pathlib import Path
from unittest.mock import patch

import dera_pq as dp
import polars as pl

from inputs import load, notes_and_cover, statements
from upstream import prepare_sec_financials as tf

# The post uses quarterly statements and monthly notes from October 2025.
QUARTERS = [
    f"{year}q{q}"
    for year in range(2011, 2027)
    for q in range(1, 5)
    if "2011q3" <= f"{year}q{q}" <= "2026q3"
]
NOTES = (
    [q for q in QUARTERS if q < "2025q4"]
    + [f"2025_{m}" for m in range(10, 13)]
    + [f"2026_{m:02}" for m in range(1, 10)]
)


def run(
    quarters,
    periods,
    output,
    *,
    data_dir=None,
    from_zips=False,
    streaming=False,
    validate=True,
    scan_zip=dp.scan_dera_zip,
    batches=1,
):
    from_zips = from_zips or streaming
    # An explicit repository must supply every input, without supplements.
    read = (
        load if data_dir is None else partial(dp.load_dera, data_dir=data_dir)
    )

    def statement_quarter(q):
        if not from_zips:
            return statements(q, load=read)
        with scan_zip(
            f"{q}.zip", streaming=streaming, validate=validate
        ) as tables:
            return statements(
                q, load=lambda table, _: tables[table], engine="streaming"
            )

    def note_period(period, filings):
        if not from_zips:
            return notes_and_cover(period, filings, load=read)
        from subset import NOTE_TABLES

        with scan_zip(
            f"{period}_notes.zip",
            tables=NOTE_TABLES,
            streaming=streaming,
            validate=validate,
        ) as tables:
            return notes_and_cover(
                period,
                filings,
                load=lambda table, _: tables[table],
                engine="streaming",
            )

    if batches > 1:
        from batch import grouped

        return grouped(
            quarters,
            periods,
            statement_quarter,
            note_period,
            output,
            calculate,
            batches,
        )

    def read_statements(folder, cache):
        frames = [statement_quarter(q) for q in quarters]
        return {t: pl.concat([f[t] for f in frames]) for t in frames[0]}

    covers = []

    def read_notes(folder, cache, sub):
        filings = sub.lazy().select(
            "adsh", pl.col("period").str.to_date("%Y%m%d")
        )
        facts = []
        for period in periods:
            note, cover = note_period(period, filings)
            facts.append(note)
            covers.append(cover)
        return pl.concat(facts)

    def read_cover_pages(folder, cache, sub):
        return pl.concat(covers).unique()

    calculate(output, read_statements, read_notes, read_cover_pages)


def calculate(
    output, read_statements, read_notes, read_cover_pages, *, adjust=True
):
    # The upstream CLI decides whether to use notes from its --notes-zips
    # argument. Here each reader uses the specified local source.
    args = [
        "prepare_sec_financials.py",
        "--zips",
        "dera",
        "--notes-zips",
        "dera_notes",
        "--cache",
        str(output.parent),
        "--output",
        str(output),
        "--tickers",
        "company_tickers_exchange.json",
    ]
    if adjust:
        args += ["--note-values", "upstream/note_values.csv"]
    with (
        patch.object(sys, "argv", args),
        patch.multiple(
            tf,
            read_statements=read_statements,
            read_notes=read_notes,
            read_cover_pages=read_cover_pages,
        ),
    ):
        tf.main()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sample", action="store_true", help="Only 2024 Q1")
    parser.add_argument("--output", type=Path)
    parser.add_argument(
        "--from-zips",
        action="store_true",
        help="Scan the cached ZIPs directly",
    )
    parser.add_argument(
        "--streaming",
        action="store_true",
        help="Stream cached ZIP members once without temporary files",
    )
    parser.add_argument(
        "--no-validate",
        action="store_false",
        dest="validate",
        help="Skip extra streaming checks on previously validated inputs",
    )
    args = parser.parse_args()
    if not args.streaming and not args.validate:
        parser.error("--no-validate requires --streaming")
    if args.sample:
        run(
            ["2024q1"],
            ["2024q1"],
            args.output or Path("sample.parquet"),
            from_zips=args.from_zips,
            streaming=args.streaming,
            validate=args.validate,
        )
    else:
        run(
            QUARTERS,
            NOTES,
            args.output or Path("financial_statements.parquet"),
            from_zips=args.from_zips,
            streaming=args.streaming,
            validate=args.validate,
        )
