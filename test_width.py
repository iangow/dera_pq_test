"""Check the experimental field counter against the package reader."""

import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
from dera_pq import _scan

from benchmark_width import build, native_reader


@unittest.skipUnless(shutil.which("cc"), "C compiler unavailable")
class TestWidth(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = cls.enterClassContext(tempfile.TemporaryDirectory())
        lib = build(Path(folder))
        cls.enterClassContext(
            patch.object(_scan, "_polars_block", native_reader(lib))
        )

    def parse(self, data, columns=None):
        return _scan._parse_block(data, ["a", "b", "c"], columns)

    def test_empty_projection_and_quoted_text(self):
        block = b'a\t\t"one ""two"""\r\nb\tc\t'
        self.assertEqual(self.parse(block, []).shape, (2, 0))
        self.assertEqual(
            self.parse(block, ["c", "b"]).rows(),
            [('one "two"', ""), ("", "c")],
        )

    def test_quoted_tab(self):
        self.assertEqual(self.parse(b'x\t"y\tz"\tq').item(0, "b"), "y\tz")

    def test_raw_width_can_hide_malformed_records(self):
        for block in (
            b"a\tb\nc\td\te\tf\n",
            b'a\t"b\tc"\n',
            b'a\t"b""\tc"\n',
        ):
            with self.subTest(block=block), self.assertRaises(pa.ArrowInvalid):
                self.parse(block, ["a"])

    def test_joined_lines(self):
        with self.assertRaisesRegex(ValueError, "number of SEC records"):
            self.parse(b'a\t"two\nlines"\tc')


if __name__ == "__main__":
    unittest.main()
