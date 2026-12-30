"""Create Chapter 4 tables from the download and process measurements."""

import csv
from pathlib import Path
from statistics import median

BOOK = Path(__file__).resolve().parent
ROOT = BOOK.parent
MIB = 2**20
GIB = 2**30


def read(name):
    with (ROOT / name).open(newline="") as stream:
        return list(csv.DictReader(stream))


def total(rows, key):
    return sum(int(row[key]) for row in rows)


def estimate(archives):
    # Model a serial downloader with a one-second wait per successful ZIP.
    net = [r for r in archives if r["source"] == "network"]
    waits = sum(float(r["write_interval_s"]) - 0.15 for r in net)
    rate = total(net, "zip_bytes") / waits / 1e6
    pair = [r for r in archives if r["period"] == "2024q1"]
    checks = [
        float(r["validation"])
        for r in read("download_timings.csv")
        if r["case"] == "first" and r["method"] == "tidy"
    ]
    check_rate = median(checks) / total(pair, "uncompressed_bytes")
    verify = check_rate * total(archives, "uncompressed_bytes")
    pause = len(archives)
    transfer = total(archives, "zip_bytes") / 1e6 / rate
    return rate, transfer, verify, pause


def cache_table(rows):
    table = [
        "| Source | Files | GB | Median seconds per file |",
        "|:--|--:|--:|--:|",
    ]
    for name, kind in [("Statements", "dera"), ("Notes", "dera_notes")]:
        for origin in ("network", "reused"):
            batch = [
                r
                for r in rows
                if r["dataset"] == kind and r["source"] == origin
            ]
            if batch:
                size = total(batch, "zip_bytes") / 1e9
                elapsed = median(float(r["elapsed_s"]) for r in batch)
                table.append(
                    f"| {name}, {origin} | {len(batch)} | {size:.2f} "
                    f"| {elapsed:.2f} |"
                )
    return "\n".join(table)


def comparison(archives, ranges, measured):
    size = total(archives, "zip_bytes")
    different = {
        (r["file"], r["last_modified_utc"], r["zip_bytes"]) for r in archives
    } ^ {(r["file"], r["last_modified_utc"], r["size"]) for r in ranges}
    if different or len(archives) != 130 or len(ranges) != 130:
        raise ValueError("The full runs must use the same 130 revisions")
    tidy = next(r for r in measured if r["method"] == "tidy")
    live = next(r for r in measured if r["method"] == "ranges")
    _, transfer, check, pauses = estimate(archives)
    step1 = transfer + check + pauses
    step23 = float(tidy["seconds"])
    complete = float(live["seconds"])
    received = total(ranges, "received")
    if received != int(live["received"]) or size != int(tidy["archive_bytes"]):
        raise ValueError("Unexpected transfer volumes")
    requests = total(ranges, "requests")
    if sum(len(r["members"].split()) for r in ranges) != 451:
        raise ValueError("Unexpected number of ZIP members")
    if any(int(r["requests"]) < 1 + len(r["members"].split()) for r in ranges):
        raise ValueError("Incomplete request log")
    return f"""
| Measure | Tidy Finance | Individual tables |
|:--|--:|--:|
| Download and verification | ≈ {step1 / 60:.1f} min | Overlaps parsing |
| Local ZIPs to final file | {step23 / 60:.1f} min | Included below |
| **Complete run** | **≈ {(step1 + step23) / 60:.1f} min** | **{complete / 60:.1f} min** |
| Response bodies | {size / 1e9:.2f} GB | {received / 1e9:.2f} GB |
| Peak RAM | {int(tidy["rss"]) / GIB:.2f} GiB | {int(live["rss"]) / GIB:.2f} GiB |
| Peak disk | {(size + int(tidy["peak_disk"])) / GIB:.2f} GiB | {int(live["peak_disk"]) / MIB:.2f} MiB |
| Retained | {(size + int(tidy["end_disk"])) / GIB:.2f} GiB | {int(live["end_disk"]) / MIB:.2f} MiB |
| Final Parquet file | {int(tidy["output"]) / MIB:.2f} MiB | {int(live["output"]) / MIB:.2f} MiB |

The live reader requested 451 tables in {requests:,} successful range
responses including the ZIP directories. It transferred
**{(1 - received / size) * 100:.1f}% fewer bytes** than a complete download.
It handled {total(ranges, "tabs"):,} records with irregular tabs and
{total(ranges, "quotes")} fields with unmatched quotes.

We sampled RAM and disk about every 50 milliseconds. Tidy Finance's peak
RAM covers the measured extraction and analysis run. Its disk figures
include the complete ZIPs plus the measured working files. At peak disk use,
temporary text files used {int(tidy["peak_extracted"]) / GIB:.2f} GiB.
The filtered cache retained {int(tidy["end_cache"]) / MIB:.1f} MiB.
Both methods exclude benchmark logs and shared reference data.
"""


def scenario(archives, analysis):
    rate, transfer, verify, waits = estimate(archives)
    mb = total(archives, "zip_bytes") / 1e6
    return f"""
For a single downloader we use a working rate of {rate:.1f} MB/s.
At that rate the transfers take about {transfer / 60:.1f} minutes.
Testing the archives adds an estimated {verify / 60:.1f} minutes. We also
allow {waits} seconds for the script's pauses.

```{{=html}}
<div class="scenario" data-size="{mb}" data-fixed="{verify + waits}"
     data-analysis="{analysis}" data-rate="{rate:.1f}">
  <label for="speed">Assumed transfer speed</label>
  <output id="rate" for="speed">{rate:.1f} MB/s</output>
  <input id="speed" type="range" min="5" max="150" step="0.1" value="{rate:.1f}">
  <div class="scale"><span>5 MB/s</span><span>150 MB/s</span></div>
  <p aria-live="polite">Estimated Tidy Finance download and verification
  <strong id="step1">{(transfer + verify + waits) / 60:.1f} min</strong>
  <br>Estimated time through final Parquet
  <strong id="complete">{(analysis + transfer + verify + waits) / 60:.1f} min</strong></p>
  <button type="button" id="reset-rate">Reset speed</button>
</div>
<script>
(() => {{
  const panel = document.querySelector('.scenario');
  const speed = panel.querySelector('#speed');
  function update() {{
    const seconds = +panel.dataset.size / +speed.value + +panel.dataset.fixed;
    panel.querySelector('#rate').textContent = (+speed.value).toFixed(1) + ' MB/s';
    panel.querySelector('#step1').textContent = (seconds / 60).toFixed(1) + ' min';
    panel.querySelector('#complete').textContent =
      ((seconds + +panel.dataset.analysis) / 60).toFixed(1) + ' min';
  }}
  speed.addEventListener('input', update);
  panel.querySelector('#reset-rate').addEventListener('click', () => {{
    speed.value = panel.dataset.rate;
    update();
  }});
  update();
}})();
</script>
```
"""


def render():
    archives = read("zip_downloads.csv")
    ranges = read("individual_downloads.csv")
    measured = read("full_timings.csv")
    analysis = float(
        next(r["seconds"] for r in measured if r["method"] == "tidy")
    )
    for name, text in {
        "zip-cache": cache_table(archives),
        "results": comparison(archives, ranges, measured),
        "speed": scenario(archives, analysis),
        "memory": memory(ranges),
        "rebuild": rebuild(),
    }.items():
        (BOOK / f"_{name}.md").write_text(text.strip() + "\n")


def memory(ranges):
    profiles = read("memory_by_source.csv")
    first, second = read("replay_timings.csv")
    peaks = [int(p["peak_rss_bytes"]) for p in profiles]
    if [p["interval"] for p in profiles[:-1]] != [r["file"] for r in ranges]:
        raise ValueError("Missing memory intervals")
    if max(peaks) != int(second["rss"]) or any(
        int(r["received"]) != total(ranges, "received")
        for r in (first, second)
    ):
        raise ValueError("Inconsistent replay measurements")
    table = [
        "| Local replay, three groups | Time (s) | Peak RAM (GiB) | Peak disk (MiB) |",
        "|:--|--:|--:|--:|",
    ]
    for label, row in (("Original client", first), ("Package reader", second)):
        table.append(
            f"| {label} | {float(row['seconds']):.1f} | "
            f"{int(row['rss']) / GIB:.2f} | {int(row['peak_disk']) / MIB:.2f} |"
        )
    bars = []
    for p, peak in zip(profiles, peaks, strict=True):
        label = f"{p['interval']} · {peak / GIB:.2f} GiB · {float(p['end_s']):.1f} s"
        bars.append(
            f'<i title="{label}" style="height:{100 * peak / max(peaks):.2f}%"></i>'
        )
    return (
        "\n".join(table)
        + f"""

```{{=html}}
<div class="ram">
  <label for="interval">Peak RAM by interval</label>
  <div class="peaks" aria-hidden="true">{"".join(bars)}</div>
  <input id="interval" type="range" min="0" max="130" value="130">
  <div class="scale"><span>61 statements</span><span>69 notes</span><span>Final</span></div>
  <output for="interval" id="reading" aria-live="polite"></output>
  <small>Move the slider to see the interval, peak RAM and end time.</small>
</div>
<script>
(() => {{
  const range = document.getElementById('interval');
  const bars = document.querySelectorAll('.peaks i');
  function show(i) {{
    range.value = i;
    bars.forEach((bar, j) => bar.classList.toggle('chosen', i === j));
    document.getElementById('reading').textContent = bars[i].title;
    range.setAttribute('aria-valuetext', bars[i].title);
  }}
  bars.forEach((bar, i) => bar.addEventListener('click', () => show(i)));
  range.addEventListener('input', () => show(+range.value));
  show(+range.value);
}})();
</script>
```
"""
    )


def rebuild():
    rows = read("merged_records.csv")
    if any(
        int(r["sec_rows"]) - int(r["parquet_rows"]) != int(r["missing_rows"])
        or r["missing_rows"] != r["embedded_newlines"]
        for r in rows
    ):
        raise ValueError("Inconsistent record counts")
    periods = len({r["source_zip"] for r in rows})
    table = [
        "| Table | Files affected | Records lost |",
        "|:--|--:|--:|",
    ]
    for name in sorted({r["table"] for r in rows}):
        group = [r for r in rows if r["table"] == name]
        table.append(
            f"| `{name}` | {len(group)} | {total(group, 'missing_rows'):,} |"
        )
    table.append(
        f"| **Total across {periods} periods** | **{len(rows)}** | **{total(rows, 'missing_rows'):,}** |"
    )
    return "\n".join(table)
