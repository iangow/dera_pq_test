"""Check four suspect Parquet inputs against the same SEC ZIP revisions."""

import argparse
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

import dera_pq as dp
import polars as pl
from polars.testing import assert_frame_equal

from full_sample import manifest
from prepare import NOTES, QUARTERS, run
from subset import NOTE_TABLES

# These are the filing quarters where the older reconstruction differed.
CASES = {
    "2014q1": ["num_notes"],
    "2016q2": ["num_notes"],
    "2017q2": ["num_notes", "txt_notes"],
}
KEYS = ["cik", "fyear"]


def records(path, table):
    """Count lines after the header, including an unterminated final row."""
    with (
        ZipFile(path) as archive,
        archive.open(table.split("_")[0] + ".tsv") as src,
    ):
        src.readline()
        rows = extra = 0
        while chunk := src.read(8 << 20):
            rows += chunk.count(b"\n")
            extra = int(not chunk.endswith(b"\n"))
        return rows + extra


def previous_file(source, table):
    name = f"{table}_{source['period']}.parquet"
    for root in (dp.dera_data_dir(), Path("supplement")):
        path = root / source["dataset"] / name
        if path.is_file():
            verify(path, source)
            return path.resolve()
    raise FileNotFoundError(name)


def verify(path, source):
    metadata = pl.read_parquet_metadata(path)
    if metadata.get("last_modified_utc") != source["last_modified_utc"]:
        raise ValueError(f"Different source revision for {path}")


def rebuild(zip_root, temp):
    for source in manifest():
        notes = source["dataset"] == "dera_notes"
        folder = temp / source["dataset"]
        folder.mkdir(exist_ok=True)
        tables = NOTE_TABLES if notes else ["num", "pre", "sub", "tag"]
        replacements = CASES.get(source["period"], []) if notes else []
        if replacements:
            archive = zip_root / "dera_notes" / source["file"]
            dp.convert_dera_file(archive, data_dir=temp, tables=replacements)
        for table in tables:
            old = previous_file(source, table)
            new = folder / old.name
            if table not in replacements:
                # Only the scratch tree is written. Reuse all other tables.
                new.symlink_to(old)
                continue
            verify(new, source)
            expected = records(archive, table)
            col = "footnote" if table == "num_notes" else "value"
            n, embedded = (
                pl.scan_parquet(old)
                .select(pl.len(), pl.col(col).str.count_matches("\n").sum())
                .collect(engine="streaming")
                .row(0)
            )
            actual = pl.scan_parquet(new).select(pl.len()).collect().item()
            print(
                old.name,
                n,
                "old rows,",
                embedded,
                "embedded newlines,",
                expected,
                "SEC records,",
                actual,
                "new rows",
                flush=True,
            )
            if actual != expected or n + embedded != expected:
                raise ValueError(f"Unexplained record count for {old.name}")


def compare(previous, reference):
    if previous.schema != reference.schema:
        raise ValueError("The two schemas differ")
    assert_frame_equal(previous.select(KEYS), reference.select(KEYS))
    changed = pl.DataFrame(
        {k: ~previous[k].eq_missing(reference[k]) for k in reference.columns}
    )
    n = changed.sum_horizontal()
    print(n.sum(), "different cells in", (n > 0).sum(), "firm-years")
    print(
        reference.select(
            pl.col("filing_date").dt.truncate("1q").alias("quarter"),
            n.alias("cells"),
        )
        .filter(pl.col("cells") > 0)
        .group_by("quarter")
        .agg(pl.len().alias("firm_years"), pl.sum("cells"))
        .sort("quarter")
    )


def audit(zip_root, previous, reference):
    target = pl.read_parquet(reference).sort(KEYS)
    compare(pl.read_parquet(previous).sort(KEYS), target)
    with TemporaryDirectory() as folder:
        temp = Path(folder)
        rebuild(zip_root, temp)
        output = temp / "financial_statements.parquet"
        run(QUARTERS, NOTES, output, data_dir=temp)
        result = pl.read_parquet(output).sort(KEYS)
        assert_frame_equal(result, target, check_exact=True)
        print("The four replacements resolve all differences.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zip-root", type=Path, required=True)
    parser.add_argument(
        "--previous", type=Path, default=Path("financial_statements.parquet")
    )
    parser.add_argument("--reference", type=Path, required=True)
    audit(**vars(parser.parse_args()))
