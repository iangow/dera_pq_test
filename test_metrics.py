"""Check per-run measurement boundaries and platform counters."""

import subprocess
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import bench_metrics as metrics
import http_benchmark


class TestMetrics(unittest.TestCase):
    def test_macos(self):
        text = """Mach Virtual Memory Statistics: (page size of 16384 bytes)
Pageins:          3000.
Pageouts:           47.
Swapins:           178.
Swapouts:           12.
Compressions:      845.
Decompressions:    223.
"""
        with (
            patch.object(sys, "platform", "darwin"),
            patch.object(subprocess, "check_output", return_value=text),
        ):
            self.assertEqual(
                metrics._pages(),
                {
                    "swap_in_pages": 178,
                    "swap_out_pages": 12,
                    "compressed_pages": 845,
                    "decompressed_pages": 223,
                },
            )

    def test_linux(self):
        text = "pgpgin 43\npswpin 93\npswpout 0\n"
        with (
            patch.object(sys, "platform", "linux"),
            patch.object(Path, "read_text", return_value=text),
        ):
            self.assertEqual(
                metrics._pages(), {"swap_in_pages": 93, "swap_out_pages": 0}
            )

    def test_measurement_boundaries(self):
        events = []

        def usage(who):
            self.assertEqual(who, metrics.resource.RUSAGE_CHILDREN)
            events.append("cpu")
            n = events.count("cpu")
            return SimpleNamespace(ru_utime=5 * n, ru_stime=2 * n)

        def pages():
            events.append("pages")
            n = events.count("pages")
            return {
                "swap_in_pages": 5 * n,
                "swap_out_pages": 7,
                "compressed_pages": 12 - n,
            }

        with (
            patch.object(metrics, "_pages", pages),
            patch.object(metrics.resource, "getrusage", usage),
            patch.object(
                metrics.os, "getloadavg", side_effect=[(1, 2, 3), (4, 5, 6)]
            ),
            patch.object(metrics, "thread_time") as clock,
            metrics.diagnostics() as row,
        ):
            events.append("work")
        self.assertEqual(events, ["pages", "cpu", "work", "cpu", "pages"])
        clock.assert_not_called()
        self.assertEqual(row["cpu_seconds"], 7)
        self.assertEqual(row["load1_start"], 1)
        self.assertEqual(row["load15_end"], 6)
        self.assertEqual(row["swap_in_pages"], 5)
        self.assertEqual(row["swap_out_pages"], 0)
        self.assertIsNone(row["compressed_pages"])
        self.assertIsNone(row["decompressed_pages"])

    def test_http_client_and_missing_counters(self):
        with (
            patch.object(metrics, "_pages", return_value={}),
            patch.object(metrics.os, "getloadavg", side_effect=OSError),
            patch.object(metrics, "thread_time", side_effect=[10, 10.25]),
            patch.object(http_benchmark, "package"),
            patch.object(http_benchmark, "measure"),
        ):
            _, row = http_benchmark.trial("download", Path("."), None, None)
        self.assertGreaterEqual(row["seconds"], 0)
        self.assertEqual(row["client_thread_seconds"], 0.25)
        self.assertEqual(row["cpu_seconds"], 0.25)
        self.assertIsNone(row["load1_start"])
        self.assertIsNone(row["swap_out_pages"])


if __name__ == "__main__":
    unittest.main()
