"""Check the post's reported coverage, keys and manual adjustments."""

from pathlib import Path

import polars as pl
from polars.testing import assert_frame_equal


def validate(df):
    assert df.shape == (90_130, 46)
    assert df["cik"].n_unique() == 13_735
    assert df["fyear"].unique().sort().to_list() == list(range(2011, 2026))
    assert df["form"].unique().to_list() == ["10-K"]
    assert df["curcd"].unique().to_list() == ["USD"]
    for key in (["cik", "fyear"], ["accession_no"]):
        assert df.select(key).drop_nulls().n_unique() == df.height, key
    notes = pl.read_csv("upstream/note_values.csv")
    assert notes.height == 33
    rows = df.join(notes, on="accession_no", validate="1:m")
    assert rows.height == notes.height
    for row in rows.iter_rows(named=True):
        assert row[row["item"]] == row["value"], row["accession_no"]
    print("90,130 unique firm-years, 13,735 firms, 33 adjustments verified")


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reference", type=Path, help="Optional released dataset"
    )
    args = parser.parse_args()
    data = pl.read_parquet("financial_statements.parquet")
    validate(data)
    if args.reference:
        keys = ["cik", "fyear"]
        expected = pl.read_parquet(args.reference)
        assert_frame_equal(
            data.sort(keys), expected.sort(keys), check_exact=True
        )
        print("All fields match the reference")
