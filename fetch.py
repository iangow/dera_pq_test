"""Fetch the pinned Tidy Finance inputs and the current SEC ticker file once."""

import hashlib
import sys
from pathlib import Path

import dera_pq as dp
import httpx

COMMIT = "d7711cd5c6bd26b787efc0cd2906e1651969cda4"
BASE = (
    f"https://raw.githubusercontent.com/tidy-finance/blog/{COMMIT}/"
    "posts/sec-financial-statements/"
)
FILES = {
    "download_sec_files.sh": "2bf15cb77662cb2e944df15d8aab3d2f7a33816bba6f5b93224f889406adf4ab",
    "prepare_sec_financials.py": "0f250ac34559158ae6ac25c60da2ea4d8a933f76fb5c1fda0f650be332a93eca",
    "note_values.csv": "dccce2f4b3f58d79881ea9f9641ce2cfdc29cf3c4a202256be790164467cdb79",
}


def fetch():
    Path("upstream").mkdir(exist_ok=True)
    for name, expected in FILES.items():
        path = Path("upstream") / name
        data = (
            path.read_bytes()
            if path.exists()
            else httpx.get(BASE + name, timeout=30).raise_for_status().content
        )
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError(f"Unexpected contents of {name}")
        if not path.exists():
            path.write_bytes(data)
    ticker = Path("company_tickers_exchange.json")
    if not ticker.exists():
        response = httpx.get(
            f"https://www.sec.gov/files/{ticker}",
            headers={"User-Agent": dp.dera_user_agent()},
            timeout=30,
        ).raise_for_status()
        if "ticker" not in response.json()["fields"]:
            raise ValueError("Unexpected SEC ticker file")
        ticker.write_bytes(response.content)


if __name__ == "__main__":
    fetch()
    if "--benchmark" in sys.argv:
        for name in ("2024q1.zip", "2024q1_notes.zip"):
            print(dp.download_dera_file(name))
