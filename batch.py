"""Keep complete company histories together when running the blog code."""

from collections import defaultdict
from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory

import polars as pl

from upstream import prepare_sec_financials as tf


def _pack(frame):
    # Filtered strings can reference a whole unfiltered block. Keep just the
    # selected data and let Parquet encode repeated accession numbers and tags.
    stream = BytesIO()
    frame.write_parquet(stream, compression_level=1)
    return stream.getvalue()


class Group:
    def __init__(self):
        self.tables = defaultdict(list)

    def add(self, key, frame):
        # Keep a schema even if this group has no cover-page items.
        if frame.height or key not in self.tables:
            self.tables[key].append(_pack(frame))

    def take(self, key):
        return pl.concat([pl.read_parquet(b) for b in self.tables.pop(key)])

    def statements(self, folder, cache):
        return {k: self.take(k) for k in ("sub", "num", "pre", "tag")}

    def notes(self, folder, cache, sub):
        return self.take("notes")

    def covers(self, folder, cache, sub):
        return self.take("cover").unique()


def _split(groups, filings, **tables):
    for i, group in enumerate(groups):
        ids = filings.filter(pl.col("batch") == i).select("adsh")
        for name, table in tables.items():
            group.add(name, table.join(ids, on="adsh", how="semi"))


def grouped(quarters, periods, statement, note, output, calculate, count):
    """Read each source once. Run the accounting for one CIK group at a time."""
    groups = [Group() for _ in range(count)]
    index = []
    for quarter in quarters:
        tables = statement(quarter)
        # Tag definitions apply to all companies. Share the encoded bytes.
        tags = _pack(tables.pop("tag"))
        for group in groups:
            group.tables["tag"].append(tags)
        filings = tables["sub"].select(
            "adsh",
            pl.col("period").str.to_date("%Y%m%d"),
            batch=pl.col("cik").cast(pl.Int64) % count,
        )
        index.append(filings)
        _split(groups, filings, **tables)
        del tables

    filings = pl.concat(index)
    for period in periods:
        facts, cover = note(period, filings.lazy().select("adsh", "period"))
        _split(groups, filings, notes=facts, cover=cover)
        del facts, cover

    parts = []
    for group in groups:
        with TemporaryDirectory(dir=output.parent) as work:
            path = Path(work) / "part.parquet"
            calculate(
                path, group.statements, group.notes, group.covers, adjust=False
            )
            parts.append(pl.read_parquet(path))

    # The pinned script recalculates aoloch for every row whenever it finds
    # any manual correction. A group may contain no such firm. Apply this
    # step once to the complete panel, then restore the final column names.
    panel = pl.concat(parts).rename({"note_items": "note_lines"})
    adjusted = tf.add_note_values(
        panel, pl.read_csv("upstream/note_values.csv")
    )
    result = (
        adjusted.select(
            tf.KEYS
            + tf.ITEMS
            + ["zero_items", pl.col("note_lines").alias("note_items")]
        )
        .with_columns(
            pl.col("zero_items", "note_items")
            .str.strip_chars(",")
            .replace("", None)
        )
        .sort("cik", "fyear")
    )
    result.write_parquet(output)
    print(f"Wrote {len(result):,} firm-years to {output}")
