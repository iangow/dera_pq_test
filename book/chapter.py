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


def comparison(archives, ranges, tidy, live):
    size = total(archives, "zip_bytes")
    _, transfer, check, pauses = estimate(archives)
    step1 = transfer + check + pauses
    step23 = float(tidy["seconds"])
    complete = float(live["seconds"])
    received = total(ranges, "received")
    if received != int(live["received"]) or size != int(tidy["archive_bytes"]):
        raise ValueError("Unexpected transfer volumes")
    requests = total(ranges, "requests")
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

The individual-table run used `dera_pq` commit `{live["dera_pq_commit"][:7]}`
with the {live["field_counter"].title()} field counter, Python {live["python"]} and Polars {live["polars"]}.
The reader requested 451 tables in {requests:,} successful range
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


def individual_runs(archives):
    """Validate the complete live measurement and the paired local replay."""
    runs = read("individual_timings.csv")
    transfers = read("individual_transfers.csv")
    profiles = read("individual_memory.csv")
    expected = {r["file"]: r for r in archives}
    order = [r["file"] for r in read("sources.csv")]
    names = {"ranges", "replay"}
    if len(runs) != 2 or {r["method"] for r in runs} != names:
        raise ValueError("Expected a live SEC run and a local replay")
    if len(transfers) != 260 or len(profiles) != 262:
        raise ValueError("Incomplete full-sample logs")
    results = {}
    for run in runs:
        method = run["method"]
        log = [r for r in transfers if r["method"] == method]
        profile = [p for p in profiles if p["method"] == method]
        if (
            len(log) != 130
            or [r["file"] for r in log] != order
            or set(order) != expected.keys()
        ):
            raise ValueError("Expected all 130 archives in source order")
        for r in log:
            source = expected[r["file"]]
            members = (
                "num.txt pre.txt sub.txt tag.txt"
                if source["dataset"] == "dera"
                else "dim.tsv num.tsv txt.tsv"
            )
            if (
                r["last_modified_utc"] != source["last_modified_utc"]
                or r["size"] != source["zip_bytes"]
                or r["members"] != members
                or int(r["requests"]) < 1 + len(members.split())
            ):
                raise ValueError(f"Unexpected ZIP or members for {r['file']}")
        if total(log, "received") != int(run["received"]):
            raise ValueError("Inconsistent transfer volume")
        intervals = [(r["file"], r["finished_s"]) for r in log]
        intervals.append(("Final calculations", run["seconds"]))
        if [(p["interval"], p["end_s"]) for p in profile] != intervals or max(
            int(p["peak_rss_bytes"]) for p in profile
        ) != int(run["rss"]):
            raise ValueError("Inconsistent memory measurements")
        if run["sha256"] != run["reference_sha256"]:
            raise ValueError("The Parquet file differs from Tidy Finance")
        results[method] = run, log, profile

    live, replay = results["ranges"][0], results["replay"][0]
    for field in (
        "dera_pq_commit",
        "tidy_commit",
        "python",
        "polars",
        "polars_threads",
        "batches",
        "field_counter",
        "reference_sha256",
    ):
        if live[field] != replay[field]:
            raise ValueError(f"Different {field} for live and replay runs")
    return results


def render():
    archives = read("zip_downloads.csv")
    original = read("full_timings.csv")
    tidy = next(r for r in original if r["method"] == "tidy")
    earlier = next(r for r in original if r["method"] == "ranges")
    runs = individual_runs(archives)
    live, ranges, _ = runs["ranges"]
    for name, text in {
        "zip-cache": cache_table(archives),
        "results": comparison(archives, ranges, tidy, live),
        "speed": scenario(archives, float(tidy["seconds"])),
        "peaks": peaks_by_phase(runs),
        "memory": memory(runs, earlier),
        "rebuild": rebuild(),
    }.items():
        (BOOK / f"_{name}.md").write_text(text.strip() + "\n")


def peaks_by_phase(runs):
    rows = [
        "| Interval | Live SEC (s) | Replay (s) | Live peak (GiB) | Replay peak (GiB) |",
        "|:--|--:|--:|--:|--:|",
    ]
    live = runs["ranges"][2]
    replay = runs["replay"][2]
    start = 0
    for phase, stop in (
        ("Statements", 61),
        ("Notes", 130),
        ("Final calculations", 131),
    ):
        elapsed, peak = [], []
        for entries in (live, replay):
            times = entries[start:stop]
            prior = float(entries[start - 1]["end_s"]) if start else 0
            elapsed.append(float(times[-1]["end_s"]) - prior)
            peak.append(max(int(t["peak_rss_bytes"]) for t in times) / GIB)
        rows.append(
            f"| {phase} | {elapsed[0]:.1f} | {elapsed[1]:.1f} | "
            f"{peak[0]:.2f} | {peak[1]:.2f} |"
        )
        start = stop
    return "\n".join(rows)


def memory(runs, earlier):
    live, replay = runs["ranges"][0], runs["replay"][0]
    client, package = read("replay_timings.csv")
    table = [
        "| Individual tables | Wall (s) | CPU (s) | Peak RAM (GiB) | Peak disk (MiB) |",
        "|:--|--:|--:|--:|--:|",
    ]
    for label, row in (
        (f"Live SEC, `{live['dera_pq_commit'][:7]}`", live),
        (f"Local replay, `{replay['dera_pq_commit'][:7]}`", replay),
        ("Live SEC, original", earlier),
        ("Local replay, original client", client),
        ("Local replay, earlier package", package),
    ):
        cpu = (
            f"{float(row['cpu_seconds']):.1f}"
            if row.get("cpu_seconds")
            else "—"
        )
        table.append(
            f"| {label} | {float(row['seconds']):.1f} | {cpu} | "
            f"{int(row['rss']) / GIB:.2f} | {int(row['peak_disk']) / MIB:.2f} |"
        )
    profiles = [runs[m][2] for m in ("ranges", "replay")]
    limit = max(int(row["rss"]) for row in (live, replay))
    bars = []
    for i, (label, profile) in enumerate(
        zip(("Live SEC", "Local replay"), profiles)
    ):
        peaks = [int(p["peak_rss_bytes"]) for p in profile]
        peak_index = peaks.index(max(peaks))
        bars.append(
            f'<div class="peaks" data-peak="{peak_index}" aria-hidden="true"'
            + (" hidden" if i else "")
            + ">"
        )
        for p, peak in zip(profile, peaks, strict=True):
            caption = (
                f"{label} · {p['interval']} · {peak / GIB:.2f} GiB"
                f" · {float(p['end_s']):.1f} s"
            )
            bars.append(
                f'<i title="{caption}" style="height:{100 * peak / limit:.2f}%"></i>'
            )
        bars.append("</div>")
    return (
        "\n".join(table)
        + f"""

```{{=html}}
<div class="ram">
  <label for="memory-source">Peak RAM by interval</label>
  <select id="memory-source">
    <option>Live SEC</option>
    <option>Local replay</option>
  </select>
  {"".join(bars)}
  <input id="interval" aria-label="Source interval" type="range" min="0" max="130">
  <div class="scale"><span>61 statements</span><span>69 notes</span><span>Final</span></div>
  <output for="interval memory-source" id="reading" aria-live="polite"></output>
  <small>Each series opens at its peak. Choose a bar or move the slider to inspect an interval.</small>
</div>
<script>
(() => {{
  const panel = document.querySelector('.ram');
  const range = panel.querySelector('#interval');
  const source = panel.querySelector('#memory-source');
  const series = panel.querySelectorAll('.peaks');
  function show(i) {{
    const bars = series[source.selectedIndex].children;
    range.value = i;
    Array.from(bars).forEach((bar, j) => bar.classList.toggle('chosen', i === j));
    panel.querySelector('#reading').textContent = bars[i].title;
    range.setAttribute('aria-valuetext', bars[i].title);
  }}
  function select() {{
    series.forEach((s, j) => s.hidden = j !== source.selectedIndex);
    show(+series[source.selectedIndex].dataset.peak);
  }}
  series.forEach(s => Array.from(s.children).forEach(
    (bar, i) => bar.addEventListener('click', () => show(i))
  ));
  range.addEventListener('input', () => show(+range.value));
  source.addEventListener('change', select);
  select();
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
