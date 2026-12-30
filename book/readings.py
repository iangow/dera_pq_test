"""Build the book from recorded trials and a small live query on local ZIPs."""

import csv
from pathlib import Path
from shutil import copyfile
from statistics import median
from zipfile import ZipFile

import chapter
import dera_pq as dp
import polars as pl

BOOK = Path(__file__).resolve().parent
ROOT = BOOK.parent
MIB = 2**20
METHODS = {
    "tidy": "Tidy Finance",
    "download": "Full ZIPs",
    "ranges": "Individual tables",
}


def read(name):
    with (ROOT / name).open(newline="") as stream:
        return list(csv.DictReader(stream))


def write(name, text):
    (BOOK / f"_{name}.md").write_text(text.strip() + "\n")


def summary():
    timing = read("http_timings.csv")
    resources = read("resources.csv")
    measures = [
        ("Elapsed", "s", "seconds"),
        ("CPU time", "s", "cpu_seconds"),
        ("Peak RAM", "MiB", "rss"),
        ("Peak disk", "MiB", "peak_disk"),
        ("Retained", "MiB", "end_disk"),
        ("Transferred", "MiB", "received"),
    ]
    html = [
        "```{=html}",
        '<table class="comparison" aria-label="2024 Q1 median results">',
        '<thead><tr><th scope="col">Measure</th>',
        *(f'<th scope="col">{name}</th>' for name in METHODS.values()),
        "</tr></thead><tbody>",
    ]
    for label, unit, field in measures:
        data = timing if unit == "s" or field == "received" else resources
        values = [
            median(float(r[field]) for r in data if r["method"] == key)
            / (1 if unit == "s" else MIB)
            for key in METHODS
        ]
        html.append(f'<tr><th scope="row">{label} <small>{unit}</small></th>')
        for key, value in zip(METHODS, values, strict=True):
            width = 100 * value / max(values)
            number = f"{value:,.2f}" if value < 100 else f"{value:,.1f}"
            html.append(
                f'<td class="{key}">{number}<span class="track">'
                f'<span style="width:{width:.3f}%"></span></span></td>'
            )
        html.append("</tr>")
    write("comparison", "\n".join([*html, "</tbody></table>", "```"]))

    for method in METHODS:
        rows = [r for r in resources if r["method"] == method]
        if {r["received"] for r in rows} != {
            r["received"] for r in timing if r["method"] == method
        }:
            raise ValueError(f"Different transfer sizes for {method}")

        def size(field, rows=rows):
            return median(int(r[field]) for r in rows) / MIB

        def display(value):
            if 0 < value < 0.001:
                return "<0.001"
            return f"{value:,.3f}"

        fields = {
            "zips": "ZIPs",
            "extracted": "Extracted text",
            "cache": "Filtered Parquet cache",
            "output": "Final Parquet file",
            "other": "Other files",
        }
        table = [
            "| Client files | At peak (MiB) | At finish (MiB) |",
            "|:--|--:|--:|",
        ]
        for field, label in fields.items():
            peak = size(f"peak_{field}")
            if field == "extracted":
                end = size("end_disk") - sum(
                    size("end_" + col) for col in fields if col != field
                )
            else:
                end = size(f"end_{field}")
            if peak or end:
                table.append(f"| {label} | {display(peak)} | {display(end)} |")
        table.append(
            f"| **Total** | **{size('peak_disk'):,.3f}** "
            f"| **{size('end_disk'):,.3f}** |"
        )
        write(f"disk-{method}", "\n".join(table))

    local = read("zip_to_final_timings.csv")
    timings("local", local, {"zip": "Tidy Finance", "stream": "Full ZIPs"})
    timings(
        "width",
        read("rust_timings.csv"),
        {"python": "Python fallback", "rust": "Rust helper"},
    )

    details = [
        "| Trial | Method | Wall | CPU | Load | Swap in / out | Compressed |",
        "|--:|:--|--:|--:|--:|--:|--:|",
    ]
    names = {"zip": "Tidy Finance", "stream": "Full ZIPs"}
    for row in local:
        load = row["load1_start"]
        load = f"{float(load):.2f}" if load else "—"
        compressed = row["compressed_pages"]
        compressed = f"{int(compressed):,}" if compressed else "—"
        details.append(
            f"| {row['trial']} | {names[row['method']]} | "
            f"{float(row['seconds']):.3f} | {float(row['cpu_seconds']):.3f} | "
            f"{load} | {row['swap_in_pages'] or '—'} / "
            f"{row['swap_out_pages'] or '—'} | {compressed} |"
        )
    write("local-diagnostics", "\n".join(details))


def timings(name, trials, labels):
    table = [
        "| Local ZIPs | Wall (s) | Range (s) | CPU (s) | Peak RAM (MiB) |",
        "|:--|--:|--:|--:|--:|",
    ]
    for key, label in labels.items():
        rows = [r for r in trials if r["method"] == key]
        times = [float(r["seconds"]) for r in rows]
        peak = median(float(r["peak_mib"]) for r in rows)
        cpu = median(float(r["cpu_seconds"]) for r in rows)
        table.append(
            f"| {label} | {median(times):.3f} | "
            f"{min(times):.3f}–{max(times):.3f} | {cpu:.3f} | {peak:,.0f} |"
        )
    write(name, "\n".join(table))


def local_inputs():
    selected = [r for r in read("sources.csv") if r["period"] == "2024q1"]
    table = [
        "| ZIP | Member | Compressed (MiB) | Unpacked (MiB) |",
        "|:--|:--|--:|--:|",
    ]
    for source in selected:
        dataset, file = source["dataset"], source["file"]
        local = dp.cached_dera(dataset).filter(file=file)
        if (
            local.height != 1
            or local["last_modified_utc"].item() != source["last_modified_utc"]
        ):
            raise ValueError(f"Expected the recorded SEC revision of {file}")
        statements = dataset == "dera"
        names = (
            ["sub.txt", "num.txt", "pre.txt", "tag.txt"]
            if statements
            else ["dim.tsv", "num.tsv", "txt.tsv"]
        )
        title = "Statements" if statements else "Notes"
        with ZipFile(dp.dera_cache_dir(dataset) / file) as archive:
            for name in names:
                info = archive.getinfo(name)
                table.append(
                    f"| {title} | `{name}` | {info.compress_size / MIB:,.2f} "
                    f"| {info.file_size / MIB:,.2f} |"
                )
    write("members", "\n".join(table))

    with dp.scan_dera_zip("2024q1.zip", table="sub", streaming=True) as sub:
        filings = (
            sub.filter(pl.col("form") == "10-K")
            .select("adsh", "cik", "filed")
            .collect(engine="streaming")
        )
    write("filings", f"This query retained **{filings.height:,}** filings.")


if __name__ == "__main__":
    summary()
    local_inputs()
    chapter.render()
    (BOOK / "data").mkdir(exist_ok=True)
    for name in (
        "http_timings.csv",
        "http_timings_optional_checks.csv",
        "resources_optional_checks.csv",
        "zip_to_final_timings_optional_checks.csv",
        "width_timings.csv",
        "rust_timings.csv",
        "http_timings_before_rust.csv",
        "resources_before_rust.csv",
        "zip_to_final_timings_before_rust.csv",
        "http_timings_before_polars.csv",
        "resources_before_polars.csv",
        "zip_to_final_timings_before_polars.csv",
        "polars_timings.csv",
        "polars_repairs.csv",
        "zip_downloads.csv",
        "full_timings.csv",
        "replay_timings.csv",
        "memory_by_source.csv",
        "merged_records.csv",
        "individual_downloads.csv",
        "individual_timings.csv",
        "individual_transfers.csv",
        "individual_memory.csv",
        "download_timings.csv",
        "resources.csv",
        "zip_to_final_timings.csv",
        "zip_to_final_timings_before_metrics.csv",
        "zip_to_final_timings_before_txt.csv",
        "zip_to_final_timings_loaded.csv",
        "txt_notes_timings.csv",
        "txt_notes_timings_loaded.csv",
        "txt_notes_repairs.csv",
        "streaming_filter_timings.csv",
    ):
        copyfile(ROOT / name, BOOK / "data" / name)
