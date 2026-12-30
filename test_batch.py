"""Check that grouping preserves annual histories and global adjustments."""

import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import polars as pl

import batch


class TestBatch(unittest.TestCase):
    def test_grouped(self):
        reads = []
        groups = []

        def statement(year):
            reads.append(year)
            ids = [f"{i}-{year}" for i in (1, 2)]
            return {
                "sub": pl.DataFrame(
                    {
                        "cik": [1, 2],
                        "adsh": ids,
                        "period": [f"{year}1231"] * 2,
                        "fyear": [year] * 2,
                    }
                ),
                "tag": pl.DataFrame({"tag": [year]}),
                "num": pl.DataFrame({"adsh": ids}),
                "pre": pl.DataFrame({"adsh": ids}),
            }

        def note(period, filings):
            reads.append(period)
            facts = filings.select("adsh").collect()
            return facts, facts.head(1)

        def calculate(path, statements, notes, covers, *, adjust):
            self.assertFalse(adjust)
            tables = statements(None, None)
            sub = tables["sub"]
            groups.append(sub["cik"].to_list())
            ids = sub["adsh"].to_list()
            self.assertEqual(tables["tag"]["tag"].to_list(), [2020, 2021])
            self.assertEqual(tables["num"]["adsh"].to_list(), ids)
            self.assertEqual(notes(None, None, sub)["adsh"].to_list(), ids)
            self.assertEqual(
                covers(None, None, sub).height, int("1-2020" in ids)
            )
            sub.select(
                "cik",
                "fyear",
                accession_no="adsh",
                **{k: pl.lit(1.0) for k in batch.tf.ITEMS},
                zero_items=pl.lit("recch"),
                note_items=pl.lit(None, pl.String),
            ).with_columns(wcapch=pl.lit(10.0)).write_parquet(path)

        changes = pl.DataFrame(
            {"accession_no": ["1-2021"], "item": ["recch"], "value": [2.0]}
        )
        with (
            TemporaryDirectory() as folder,
            patch.object(batch.tf, "KEYS", ["cik", "fyear", "accession_no"]),
            patch.object(pl, "read_csv", return_value=changes),
        ):
            output = Path(folder) / "result.parquet"
            batch.grouped(
                [2020, 2021], ["notes"], statement, note, output, calculate, 2
            )
            self.assertEqual(list(Path(folder).iterdir()), [output])
            frame = pl.read_parquet(output)

        self.assertEqual(reads, [2020, 2021, "notes"])
        self.assertEqual(groups, [[2, 2], [1, 1]])
        self.assertEqual(
            frame["note_items"].to_list(), [None, "recch", None, None]
        )
        self.assertEqual(
            frame["zero_items"].to_list(), ["recch", None, "recch", "recch"]
        )
        # A correction for CIK 1 also triggers recalculation for CIK 2.
        self.assertEqual(frame["aoloch"].to_list(), [6.0, 5.0, 6.0, 6.0])
