"""Use the package's direct SEC reader for live runs and local replays."""

import argparse
import re
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

import dera_pq as dp
from dera_pq.download import _SOURCES

import prepare
from download_benchmark import AGENT


def run(root, output, validate, *, manifest=None, record=None, batches=1):
    if root is None and not manifest:
        raise ValueError("Live requests require pinned revisions")
    replay = nullcontext()
    if root is not None:
        if not re.fullmatch(r"http://127\.0\.0\.1:\d+", root):
            raise ValueError("Expected the local HTTP replay")
        replay = patch.dict(
            _SOURCES,
            {
                name: replace(src, base=root + urlsplit(src.base).path)
                for name, src in _SOURCES.items()
            },
        )

    def scan(file, *, tables=None, streaming, validate):
        return dp.scan_dera_sec(
            file,
            tables=tables,
            user_agent=AGENT if root else None,
            validate=validate,
            last_modified_utc=manifest[file] if manifest else None,
            on_complete=record,
        )

    with replay:
        prepare.run(
            prepare.QUARTERS if manifest else ["2024q1"],
            prepare.NOTES if manifest else ["2024q1"],
            output,
            streaming=True,
            validate=validate,
            scan_zip=scan,
            batches=batches,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--no-validate", action="store_true")
    args = parser.parse_args()
    run(args.root, args.output, not args.no_validate)
