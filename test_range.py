"""Regression tests for record repairs in the individual table experiment."""

import io
import unittest
from collections import Counter

from dera_pq._notes import NoteMember
from dera_pq._scan import arrow_batches
from dera_pq._tables import NOTES_SPECS


class TestNotes(unittest.TestCase):
    def test_text_records(self):
        names = NOTES_SPECS["txt_notes"]["columns"].split()
        prefix = b"\t" * (len(names) - 1)
        raw = io.BytesIO(
            b"".join(
                prefix + v + b"\r\n"
                for v in (
                    b'"LIBOR',
                    b"next",
                    b"a\tb",
                    b'"two ""words"""',
                )
            )
        )
        raw.name = "txt.tsv"
        counts = Counter()
        source = NoteMember(raw, counts)
        lines = []
        while block := source.read(8):
            with arrow_batches(io.BytesIO(block), names, True) as reader:
                lines.extend(reader.read_all()["value"].to_pylist())
        self.assertEqual(lines, ['"LIBOR', "next", "a b", 'two "words"'])
        self.assertEqual(counts, Counter(quotes=1, tabs=1))

    def test_numeric_footnote(self):
        names = NOTES_SPECS["num_notes"]["columns"].split()
        fields = [b""] * len(names)
        fields[names.index("footnote")] = b'"stray'
        raw = io.BytesIO(b"\t".join(fields))
        raw.name = "num.tsv"
        counts = Counter()
        block = NoteMember(raw, counts).read(4)
        with arrow_batches(io.BytesIO(block), names, True) as reader:
            self.assertEqual(
                reader.read_all()["footnote"].to_pylist(), ['"stray']
            )
        self.assertEqual(counts, Counter(quotes=1))


if __name__ == "__main__":
    unittest.main()
