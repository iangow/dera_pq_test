# From DERA Parquet to annual financial statements

This project reproduces the data for Christoph Scheuch’s
[Free Financial Statements from the SEC](https://github.com/tidy-finance/blog/blob/d7711cd5c6bd26b787efc0cd2906e1651969cda4/posts/sec-financial-statements/index.qmd).
It reads local Parquet tables or SEC ZIPs with `dera_pq` and uses the post’s code
for sample selection and the 34 accounting items.

The full run produced **90,130 firm-years for 13,735 firms** in fiscal years
2011–2025. The output is `financial_statements.parquet`. Its 46 columns include
identifiers, accounting items, and indicators for assumed zeros and items
drawn from the notes. Monetary amounts and share counts are in millions.

## Read the Quarto book

[From SEC filings to financial statements](book/index.qmd) compares Tidy
Finance, full ZIP downloads and individual-table requests
for 2024 Q1, then examines the full sample. The book uses this project’s
editable Python dependency. With the two local ZIPs in place, run
`uv run --locked python book/readings.py` once on a new checkout so that
Quarto can index the included tables. Then run `quarto render book`
from this directory. Open `book/_book/index.html`.
Rendering refreshes a small example and reads the saved benchmark CSVs.
It does not download the full sample.

To repeat the resource measurements run
`OMP_NUM_THREADS=4 uv run --no-sync --with psutil==7.2.2 python profile_http.py`.
The sampler monitors the process tree and the files under a fresh
temporary directory for each method. [Chapter 4](book/full-sample.qmd)
gives the separate commands for the full sample. Use a new output folder
for each run.

The full individual-table comparison calls `dp.scan_dera_sec()`. Use
`--replay "$ZIP_ROOT"` in place of `--live` to serve the pinned archives
over loopback. The default groups whole companies into three batches.
The [recorded runs](individual_timings.csv) used `dera_pq` commit
`20f3a72` with the Rust field counter and four Polars threads. See the
[per-archive transfers](individual_transfers.csv) and
[interval memory peaks](individual_memory.csv). The `ranges` rows used
the live SEC server and the `replay` rows used the local HTTP server.
The earlier [live run](full_timings.csv) used one group. Both
[earlier replays](replay_timings.csv) used three.

## Try one quarter

From this directory, with the local inputs configured, run

```sh
uv run --locked python prepare.py --sample
```

This writes `sample.parquet` using only the statements and notes from 2024 Q1.
To see what goes into that calculation, start with the 10-K filings.

```python
import dera_pq as dp
import polars as pl

filings = (
    dp.load_dera("sub", "2024q1")
    .filter(pl.col("form") == "10-K")
    .select("adsh", "cik", "filed")
)
filings.select(pl.len()).collect()
```

There are 3,974 filings. The full selection takes two more steps.

```python
from inputs import statements
from upstream import prepare_sec_financials as tf

tables = statements("2024q1")
sample = tf.select_filings(tables)
sample.select("cik", "fyear", "accession_no", "filing_date").head()
```

[`statements()`](inputs.py) matches each filing to its current-year facts,
presentation lines and tags. The post’s `select_filings()` requires positive
consolidated assets in USD and keeps one filing per firm-year. In this quarter
30 filings lack a qualifying positive asset value and four report it in
another currency. That leaves 3,940 firm-years for 3,937 firms. The filing
quarter and fiscal year can differ.

## Build just the required tables

The project uses all four statement tables and three of the eight notes
tables. For one quarter the incremental update takes two calls.

```python
import dera_pq as dp

dp.update_dera(files=["2024q1.zip"], data_dir="subset")
dp.update_dera(
    files=["2024q1_notes.zip"],
    tables=["num_notes", "dim_notes", "txt_notes"],
    data_dir="subset",
)
```

[The build script](subset.py) reads the exact filenames from
[sources.csv](sources.csv). It keeps Parquet files in a separate directory
and shares the ZIP cache. The default update checks current SEC revisions.
Use `--offline` to rebuild from local ZIPs without contacting the SEC.
Supply `--output` to run the post's accounting code on just this repository.

```sh
uv run --locked python subset.py --sample --offline --output subset/sample.parquet
```

Omit `--sample` to request the 61 statement and 69 notes ZIPs used in
the post. That produces 451 tables across the two data sets. For the full
run, choose a `--data-dir` and a `RAW_DATA_DIR` with enough space to keep
both the Parquet files and the original ZIPs. For example, on an external
drive with the ZIP cache already configured, run

```sh
uv run --locked python subset.py --data-dir /Volumes/OWC3/dera_pq_test/subset \
    --output /Volumes/OWC3/dera_pq_test/subset/financial_statements.parquet
```

## Reproduce the full data

```sh
POLARS_MAX_THREADS=4 uv run --locked python prepare.py
uv run --locked python validate.py
```

[`inputs.py`](inputs.py) contains the Polars queries. It joins dimensions within
each notes period and uses the typed Parquet dates, numbers and flags.
[`prepare.py`](prepare.py) substitutes three readers for the duration of the
upstream script’s `main()` call. All accounting rules, cover-page corrections
and manual adjustments run in the [pinned Tidy Finance script](https://github.com/tidy-finance/blog/blob/d7711cd5c6bd26b787efc0cd2906e1651969cda4/posts/sec-financial-statements/prepare_sec_financials.py).
The project ends at the SEC dataset used in the post. It requires no WRDS
connection.

The original full Parquet run took **120.72 seconds** on this Mac with four Polars threads.
macOS `/usr/bin/time -l` reported 5.01 GiB maximum resident set size and
18.28 GiB peak memory footprint. These are different measures. Allow ample
memory for the full run.

[`validate.py`](validate.py) checks the reported counts, fiscal years, form,
currency, unique firm-year and accession keys, and all 33 values in
[`note_values.csv`](https://github.com/tidy-finance/blog/blob/d7711cd5c6bd26b787efc0cd2906e1651969cda4/posts/sec-financial-statements/note_values.csv).
The [full-sample comparison](book/full-sample.qmd) checks all 46 columns.
Both [individual-table runs](range_scan.py) matched the Tidy Finance
output byte for byte. The live SEC run took 9.9 minutes and peaked
at 3.00 GiB of RAM. Replaying the same requests locally took
193.0 seconds and peaked at 3.16 GiB.
Tidy Finance took 6.6 minutes from cached ZIPs. Its estimated total of
35.1 minutes includes downloading and testing the ZIPs.
See the [Tidy Finance measurements](full_timings.csv),
[ZIP log](zip_downloads.csv) and [original live log](individual_downloads.csv).

**Check older Parquet files before reusing them.** Two runs against the
same existing repository agreed with each other, yet 462 cells differed
from the ZIP-based result. Four local notes tables with merged records explained the differences. [The audit](audit_notes.py) verifies
the revisions and tests the effect of rebuilding just those tables in a
temporary directory. This recovered 921,193 merged records and eliminated
all 462 differences. The original files stay in place.

A separate [repository audit](merged_records.csv) found 43 affected
files across 27 periods. It covers five notes tables, including tag
definitions and presentation labels outside this example. The CSV lists
each affected filename, source ZIP, revision, field names and row counts.
The new readers cannot fix an existing file until it is rebuilt.
Match the recorded revision before comparing counts. Use a separate
`data_dir` to test a rebuild and `force=True` in `dp.update_dera()` to
rebuild tables when their SEC revisions have not changed.

The [Hugging Face file](https://huggingface.co/datasets/tidy-finance/financial-statements)
returned HTTP 401, so comparison with the released file remains open.
To check an available copy, run
`uv run --locked python validate.py --reference /path/to/release.parquet`.

## Benchmark scope

All timings below use **2024 Q1 only**. The two ZIPs total 709.3 MiB.
The full reproduction above covers [130 ZIPs](sources.csv), including 61
statement quarters and 69 notes periods. The ticker list and manual
adjustments are local in all comparisons. Each benchmark is a separate
experiment. Machine load varied, so compare methods within each table.

To reproduce the accelerated runs from an editable checkout, build
the helper once with Rust and Cargo installed. Run the following
commands from `dera_pq_test`.

```sh
(cd ../dera_pq/python && uv run --locked --with maturin maturin develop --release --locked --skip-install)
uv run --locked dera-pq doctor --json
```

Check that `field_counter` is `rust`. The Python fallback supports
the same queries. Rendering the book from saved results works
without Rust.

### CPU time, load and swapping

[The measurement helper](bench_metrics.py) snapshots the following counters
around each run. The snapshots and the comparison with the reference
fall outside the wall timer.

* `cpu_seconds` adds user and system CPU seconds for the child processes
  that the benchmark waits for. This includes work on all their threads,
  so CPU time can exceed elapsed time. For downloads and HTTP trials it
  also includes the calling client thread. The local server threads and
  the separate resource sampler are excluded. The CSV reports each
  component separately.
* `started_utc` and `logical_cpus` identify the start time and machine
  capacity. `load1_start` and `load1_end` record the system's one-minute
  load average at each boundary. The CSV also includes five- and
  fifteen-minute averages. These measures include recent benchmark runs
  and other activity on the machine.
* `swap_in_pages` and `swap_out_pages` are changes in system-wide page
  counters from `vm_stat` on macOS or `/proc/vmstat` on Linux. The CSV
  includes `page_bytes`. On macOS we also record pages compressed and
  decompressed in memory. Blank values mean that a counter was unavailable
  or reset. Zero means the counter did not increase.

The [ZIP-to-final trials](zip_to_final_timings.csv), [paired text-note
trials](txt_notes_timings.csv), [parser trials](polars_timings.csv),
[field-count trials](rust_timings.csv), [HTTP trials](http_timings.csv) and
[resource profiles](resources.csv) include these fields.

## From HTTP to the final Parquet file

Run the [end-to-end benchmark](http_benchmark.py) with the two ZIPs in
`RAW_DATA_DIR` and the pinned scripts in `upstream/`.

```sh
OMP_NUM_THREADS=4 uv run --locked python http_benchmark.py --reps 3
```

In each of [three trials](http_timings.csv) we start with an empty client
cache, serve unmodified SEC archives from a local HTTP server and stop
after writing the final Parquet file. The timer includes requests, pacing,
decompression, integrity checks, selection and accounting. It excludes
server setup, reference generation and comparisons. We rotate the order
and give each Python process four Polars threads. Both `dera_pq` methods
use the same parser for decompressed blocks.

The current queries use the filing joins to select 10-Ks. We kept the
[timings](http_timings_early_ids.csv) and [resource measurements](resources_early_ids.csv)
from the experiment with extra filing lookups, as well as the
[timings](http_timings_previous.csv) and [resource measurements](resources_previous.csv)
from before the reader changes. Use the [paired comparisons](#filtering-before-conversion)
below to assess the effect of one change at a time.

| 2024 Q1 pipeline | HEAD | GET | Response bodies | Wall (s) | CPU (s) |
| :--- | ---: | ---: | ---: | ---: | ---: |
| Tidy Finance, both ZIPs and a new filtered cache | 0 | 2 | 709.3 MiB | 25.393 | 26.818 |
| `dera_pq`, both ZIPs followed by streaming | 2 | 2 | 709.3 MiB | 7.063 | 11.327 |
| Individual table downloads | 0 | 9 | 562.6 MiB | 4.321 | 8.405 |

The table reports medians. Both package methods used the Rust helper.
We kept [timings](http_timings_before_rust.csv) and
[resource profiles](resources_before_rust.csv) before enabling Rust, and [timings](http_timings_before_polars.csv)
and [resource profiles](resources_before_polars.csv) for the Arrow parser.
The [earlier timings](http_timings_before_txt.csv)
and [resource profiles](resources_before_txt.csv) predate the
text-note changes.

The two full downloads retain their usual archive tests. Tidy Finance
runs `unzip -tq` and `dera_pq` tests the ZIPs in Python. The [replication client](range_scan.py)
uses a [byte range](https://www.rfc-editor.org/rfc/rfc9110.html#section-14.2)
to read the last 4 KiB of each ZIP, which contains its directory in these
two archives. Seven more requests fetch the compressed members for
`sub`, `num`, `pre`, `tag`, `num_notes`, `dim_notes` and `txt_notes`.
The package checks the response ranges and revision, decompresses each
member as it arrives and checks its CRC. It saves 20.7% of the transferred
bytes. It leaves no reusable ZIPs and cannot check the unrequested members.
The quarterly experiment uses the local replay server. The separate full-sample command streams the same kinds of requests from the SEC.

Both timed `dera_pq` routes include all streaming checks. All nine timed
outputs matched the fresh Tidy Finance reference, including types and
values in 3,940 rows and 46 columns after sorting by CIK and fiscal year.
We kept the [timings](http_timings_optional_checks.csv) and
[resource profiles](resources_optional_checks.csv) for the last run
that skipped the optional checks.

These are local HTTP timings. An internet connection adds latency and
bandwidth constraints. In a separate live test, two requests to SEC.gov
read the ZIP directory and `sub.txt` using 533,727 bytes. All 6,028 rows
and 36 columns matched the local table, including 3,974 10-Ks.

## Time the downloads separately

To repeat the comparison with both 2024 Q1 ZIPs in `RAW_DATA_DIR` and
the pinned Tidy Finance script in `upstream/`, run

```sh
uv run --locked python download_benchmark.py
```

The [benchmark](download_benchmark.py) serves the two cached ZIPs
(709.3 MiB combined) over HTTP on this Mac. It runs the Tidy Finance
`fetch` function for just these filenames and calls `download_dera_file()`
once per file. Separate temporary directories keep the original cache
untouched. Bash, curl and unzip must be available. The timer covers both
files, including the downloaders’ pacing and integrity checks. It excludes
process startup, server setup, preparation of partial files and the final
byte comparisons. The [three trials](download_timings.csv) measure local
overhead. Actual SEC transfer times depend on the connection and server.

| Starting point | Tidy Finance | `dera_pq` default | `dera_pq` with `check_revision=False` |
|:---|---:|---:|---:|
| Empty cache | 23.747 s | 4.664 s | |
| Half of each ZIP downloaded | 22.640 s | 4.430 s | |
| Both ZIPs cached | 5 ms | 332 ms | 0.6 ms |

Cells show median elapsed time. We tested the optional setting only for
a cache hit. Both downloaders transferred 743,780,388 bytes on the first
pass and 371,890,194 bytes when resuming from halfway. Every file matched
its source byte for byte.

Most of the difference on a first download came from testing the ZIPs.
The median time for `unzip -tq` was 20.403 seconds and for Python’s
ZIP validation it was 3.017 seconds. The requested delays added about
2.0 and 0.6 seconds respectively. The raw CSV gives separate timings for
transfers, verification and delays. The total includes other work such as
checking revisions and recording metadata.

That comparison measures the two downloaders on this Mac. Tidy Finance
calls the system `unzip -tq`. Python’s `ZipFile.testzip()` also decompresses
each member and checks its CRC. `dera_pq` additionally checks that the SEC
tables are present and member names are unique. The ZIP-to-Parquet benchmarks
below start with local files and omit this download validation step.

With a populated cache, Tidy Finance skips existing filenames. By default,
`dera_pq` makes two HEAD requests to check for revisions and transfers
no ZIP data when they are unchanged. To reuse a cached ZIP without
checking the remote revision, use

```python
path = dp.download_dera_file("2024q1.zip", check_revision=False)
```

Python still checks the ZIP directory for the expected members. A missing
or unusable archive follows the usual download rules. To avoid all network
requests in this project, use `prepare.py --from-zips` or `subset.py --offline`
with all required files already in the cache.

## Go directly from ZIPs to Polars

The direct reader uses the same filters as the Parquet version. For example,
this returns the 3,974 candidate filings without creating any Parquet tables.

```python
import dera_pq as dp
import polars as pl

with dp.scan_dera_zip("2024q1.zip", table="sub", streaming=True) as sub:
    filings = (
        sub
        .filter(pl.col("form") == "10-K")
        .select("adsh", "cik", "filed")
        .collect(engine="streaming")
    )
```

For a full 2024 Q1 calculation from the two cached ZIPs, choose either
temporary files or streaming. The last command benchmarks both against
the pinned Tidy Finance script.

```sh
uv run --locked python prepare.py --sample --from-zips --output direct.parquet
uv run --locked python prepare.py --sample --streaming --output stream.parquet
uv run --locked python benchmark.py --streaming --reps 5
```

### Read numeric notes once

The original Tidy Finance script extracts `num.tsv` (`num_notes`) twice
when building its cache, once for accounting facts and once for cover
pages. [`notes_and_cover()`](inputs.py) selects their
combined set of tags and joins the filing dates once. It marks each row
for either or both uses. Accounting facts require a matching reporting
date, zero or four quarters and no co-registrant. Shares outstanding can
have a later measurement date. Lease disclosures need a matching date.

We collect the selected numeric rows once per period. The accounting
calculation joins those marked as facts to `dim_notes`. The cover-page
calculation combines the rows marked for the cover with `txt_notes`.
In a separate check, the one-pass and two-pass queries produced identical
intermediate tables with 83,877 facts and 15,766 cover-page items. Tracing
the ZIP reads confirmed that the one-pass run opened each of the seven
members exactly once.

With `--from-zips`, `dera_pq` extracts each requested member to a temporary
file. With `--streaming`, `dera_pq` sends batches to Polars directly.
In streaming mode a second query on the same LazyFrame opens the member
again.
[Arrow’s stream interface](https://arrow.apache.org/docs/format/CStreamInterface.html)
only advances to the next batch. Polars’ `scan_arrow_c_stream()` therefore
needs a fresh reader to repeat a scan.

### Filtering before conversion

The streaming reader cleans `tag` and `form` first, then fields such as
`adsh`, `qtrs` and `coreg`. Polars can apply filters on those columns before
converting dates and amounts. Polars parses the requested columns
directly from blocks of about 8 MiB, ending at record boundaries.
Decompression remains sequential for each ZIP member.

In [the current queries](inputs.py), filtering by tag left 275,727 of
9,101,360 `num_notes` amounts to convert in 2024 Q1. In `num`, filtering
on `qtrs` and `coreg` before converting amounts reduced the count from
3,428,694 to 2,979,471. The joins on `adsh` select the relevant filings
and supply their reporting dates. This works for both the accounting
and cover-page selections.

Four [earlier comparisons](streaming_filter_timings.csv) used the Arrow
parser with validation on. For each comparison we ran each version
four times, alternating which ran first. All 32 outputs matched the Tidy
Finance reference. Compare times within each row as system load varied.

| Change between runs | Before (s) | After (s) |
|:--|--:|--:|
| Update the reader, keep the original query | 6.238 | 5.035 |
| Update the reader and add early filing lookups | 6.266 | 5.389 |
| Start with parallel parsing, add staged conversions and filing lookups | 6.231 | 7.033 |
| Use the updated reader throughout, add only the filing lookups | 7.856 | 8.563 |

The first row uses the query we kept. In the CSV, `parser_only` uses
the parallel Arrow parser with the earlier conversion order. The
`updated` reader also moves selection fields ahead of dates and amounts.
The experimental `early_ids` query checked filing identifiers before
the joins. It reduced the number of amounts to convert to 201,164 in
`num_notes` and 2,215,803 in `num`, but took longer in three of four
pairs with the updated reader. The joins already do that selection,
so we dropped the extra lookups.

### From the two local ZIPs to the final Parquet file

```sh
OMP_NUM_THREADS=4 uv run --locked python benchmark.py --zip-to-final --reps 6
```

This comparison starts with both ZIPs already on disk. The timer includes
process startup, all extraction, the accounting calculations and the final
write. Tidy Finance writes six filtered Parquet files (10.4 MiB) to a new
cache, then reads them back. The streaming reader decompresses up to one
block ahead while parsing the current block. `pl.collect_all()` lets Polars
run independent scans together. The queries read the seven members once
each and write only the final file.

| 2024 Q1 pipeline | Wall (s) | Wall range (s) | CPU (s) | Peak RSS (MiB) |
| :--- | ---: | ---: | ---: | ---: |
| Tidy Finance (`zip`) | 4.902 | 4.719–5.285 | 8.635 | 2,401 |
| `dera_pq` (`stream`) | 2.988 | 2.913–3.179 | 8.410 | 1,861 |

The [six pairs](zip_to_final_timings.csv) alternate which method runs
first. Each process has four Polars threads. The table shows medians
and the range of elapsed times. All 12 outputs matched exactly across
3,940 rows and 46 columns. Streaming with Rust finished sooner in all
six pairs, with 39% lower median elapsed time and 3% lower median CPU time.

The starting one-minute load ranged from 4.62 to 5.40 on a Mac with
14 logical CPUs. The system swapped in four pages and swapped out
none. Memory compression occurred during all six Tidy Finance runs
and none of the streaming runs. These counters cover the entire machine.

The [last three-way comparison](zip_to_final_timings_optional_checks.csv)
included an option to skip some streaming checks. Both package readers
now run those checks on every scan.

We saved the [previous Python runs](zip_to_final_timings_before_rust.csv),
[the last Arrow results](zip_to_final_timings_before_polars.csv),
[the earlier text reader](zip_to_final_timings_before_txt.csv),
[a run under heavier load](zip_to_final_timings_loaded.csv)
and the runs [before collecting CPU data](zip_to_final_timings_before_metrics.csv),
[with extra filing lookups](zip_to_final_timings_early_ids.csv)
and [before the reader changes](zip_to_final_timings_previous.csv).

### Parsing decompressed blocks

Polars can fill in missing fields on short rows and ignore surplus
fields when a query selects only some columns. Counting tabs across
an entire block can miss a short row followed by a long row.

The optional Rust helper counts tabs on each physical line before
Polars selects columns. It reads the decompressed bytes in place.
If a quoted tab could mask a missing field, a line has the wrong
width or the helper is unavailable, the reader appends a temporary
field and verifies its position after parsing. Both paths compare
the parsed row count with the number of physical lines.

If a record has the wrong width or the quoting is ambiguous, the
reader retries that block with Arrow. A 2014 Q2 numeric footnote, for
example, begins with one quoted phrase and contains a second one. The
fallback preserves the quotation marks around the second phrase.
Retrying a block requires no additional ZIP read or HTTP request.

We checked the Rust reader against the previous Python field check on
[67 tables from 28 quarters](polars_repairs.csv), including all 43
files in the [earlier row-loss audit](merged_records.csv).
All 209,498,429 records matched in order, including every field before
type conversion. Both readers repaired 84 rows with extra tabs and
142 fields with unmatched quotes. The Rust build retried 854 of 5,322
blocks with Arrow in memory. No table required a restart. Polars handled
all 324 blocks of `num_notes` and `txt_notes` for 2024 Q1.

This comparison covers streaming queries. When building a reusable
Parquet repository, `convert_dera_file()` can reread a whole table
to preserve the wording of footnotes and record parsing diagnostics.
The Rust helper applies to queries through `scan_dera_zip()` with
`streaming=True` and `scan_dera_sec()`.

### Comparing field counts

We ran [six pairs](rust_timings.csv) on the cached 2024 Q1 ZIPs,
alternating which method went first. Both used the same installed
wheel. For the fallback runs we disabled just the Rust helper.
Every run included all checks, accounting calculations and the final
Parquet write.

| Field check | Wall (s) | Wall range (s) | CPU (s) | Peak RSS (MiB) |
|:--|--:|--:|--:|--:|
| Python fallback | 3.434 | 3.381–3.482 | 8.512 | 1,897 |
| Rust helper | 2.924 | 2.908–2.955 | 8.309 | 1,863 |

The Rust helper finished sooner in all six pairs. Median elapsed time
fell by 0.510 seconds (15%) and CPU time fell by 0.203 seconds (2.4%).
All 12 outputs matched Tidy Finance exactly. We also kept the
[earlier C experiment](width_timings.csv).

```sh
OMP_NUM_THREADS=4 uv run --locked python benchmark.py --rust --reps 6
```

To repeat the [C prototype](benchmark_width.py) measurements, run
`benchmark.py --width --reps 6` with the universal wheel and a C compiler.

### Earlier comparison of Arrow and Polars

These [earlier paired trials](polars_timings.csv) predate the removal of
the validation switch. We alternated the Arrow and Polars parsers on
the same 2024 Q1 ZIPs. Both used the faster text-note preprocessing
described below. Each row shows medians from four complete runs.

| Checks | Parser | Wall (s) | CPU (s) | Peak RSS (MiB) |
| :-- | :-- | --: | --: | --: |
| On | Arrow | 3.455 | 10.776 | 2,027 |
| On | Polars | 3.335 | 8.240 | 1,906 |
| Off | Arrow | 2.857 | 10.057 | 2,029 |
| Off | Polars | 3.330 | 8.251 | 1,901 |

The Polars reader used less CPU time and less peak memory in all
eight pairs. With validation on, it finished sooner in all four pairs.
Median CPU time fell by 24% and elapsed time by 3%. With validation
off, median CPU time fell by 18%, but elapsed time rose by 17%.

We also tried omitting the temporary final field in four diagnostic
runs with validation off. Median wall time fell from 3.330 to 2.763
seconds. That change alone was enough to reverse the slowdown, but
it could let a short record or an extra tab go undetected. Both modes
kept the field-count check. The CSV labels the previous
reader `prior`, the package `current` and the diagnostic version `probe`.
All 20 outputs matched Tidy Finance exactly.

### Faster text-note processing

These earlier tests used Arrow for both versions. We changed the reader
to check for unmatched quotes using byte searches and let Arrow check
field counts as it parsed `txt_notes`. A malformed block could be
repaired and retried in memory. A [comparison of 18 earlier quarters and
2024 Q1](txt_notes_repairs.csv) matched all 11,563,299 text records in
order, including the same 84 tab repairs and 15 quote repairs.

We alternated the previous reader (`36aa163`) and the revised reader on
the same 2024 Q1 ZIPs. The query, thread settings and final write stayed
the same. We ran four pairs per validation setting and repeated the
experiment after memory pressure eased. All 32 outputs matched Tidy
Finance exactly. The table shows medians from the second set of trials.

| Checks | Reader | Wall (s) | CPU (s) | Peak RSS (MiB) |
| :-- | :-- | --: | --: | --: |
| On | Previous | 5.056 | 12.755 | 2,020 |
| On | Revised | 3.633 | 11.254 | 2,018 |
| Off | Previous | 4.158 | 11.630 | 2,040 |
| Off | Revised | 2.969 | 10.412 | 2,010 |

The revised reader finished sooner and used less CPU time in all 16
pairs across the [first set](txt_notes_timings_loaded.csv) and the
[repeat](txt_notes_timings.csv). In the repeat, median wall time fell
by 28% with checks on and 29% with checks off. The corresponding savings
in CPU time were 12% and 10%.

The Mac compressed memory during every run of the first set and none
of the repeat runs. Median peak RSS was higher for the revised reader
in the first set. That difference disappeared in the repeat.

### What validation covers

The local ZIP and direct SEC streaming readers always check member
names, column headers and field counts. They also

1. Require one parsed row per physical line in each block.
2. Check for unmatched opening quotes left in `num_notes` after repair.
3. Ask Polars to check each batch against its declared names and types.

The pinned Tidy Finance reader treats quotes literally and truncates
extra fields. Its ZIP integrity test is separate. If a streaming scan
fails, use `--from-zips` to try the whole-member repairs.

Before the read-ahead and quote-search changes, [36 runs](validation_timings.csv)
compared the original streaming reader with each extra check disabled in
turn, all three disabled and the single-use Arrow stream. All outputs
matched. Disabling all three reduced the median from 16.394 to 13.902
seconds. The Arrow stream took 13.477 seconds. This accounts for about
85% of that earlier gap. The separate checks interact and elapsed times
varied substantially, so their individual differences are not additive.

### Earlier comparison of streaming readers

These measurements predate the changes to the reader and queries above.
The [five trials](streaming_timings.csv) rotate the order so each method
runs once in each position. Every run starts a fresh Python process with
four Polars threads and includes all accounting calculations and the final
write. Tidy Finance builds its filtered cache from scratch each time.
All 25 results matched the Tidy Finance reference exactly after sorting
by CIK and fiscal year, across 3,940 rows and 46 columns. Verification
runs outside the timer.

| Method | Median seconds | Range in seconds | Median peak RSS (MiB) |
|:---|---:|---:|---:|
| Tidy Finance (`zip`) | 5.400 | 5.230–5.635 | 2,408 |
| `dera_pq`, temporary files (`direct`) | 5.915 | 5.790–7.859 | 2,029 |
| Polars Arrow stream, one pass (`arrow`) | 6.060 | 5.900–6.480 | 2,414 |
| `dera_pq`, one pass (`stream`) | 9.256 | 9.131–9.992 | 1,751 |
| `dera_pq`, two passes over `num_notes` (`twice`) | 13.251 | 13.176–14.139 | 1,808 |

Reading `num_notes` once cut median elapsed time by
about 4 seconds (30%) in the package streaming runs.
The fastest `dera_pq` route used temporary files and took 10% longer
than Tidy Finance. The single-use Polars stream took 12% longer than
Tidy Finance. The package’s one-pass stream had the lowest median peak
RSS, about 27% below the single-use Polars stream.

The [benchmark alternatives](benchmark_scan.py) use the same typed
`dera_pq` queries. The two-pass version leaves the numeric selection lazy
so each consumer reads it separately. The Arrow version feeds PyArrow CSV
batches through a Python generator to `pl.scan_arrow_c_stream()`. Passing
the CSV reader directly stalled on a large ZIP member in this environment.
The Arrow version assumes regular records. The package also checks for
malformed records and lets Arrow skip unneeded columns. These timings
compare complete readers, including those differences.

For archives that need repairs, use `--from-zips`. The Polars Arrow
alternative is only used for the 2024 Q1 benchmark. For repeated work
across many periods, the local Parquet repository avoids decompression.

### Earlier memory comparison

We compared Tidy Finance with two versions of the direct reader on the
same 2024 Q1 ZIPs. [The six trials](memory_timings.csv) cover all six
possible orders of the three methods. Each ran in a fresh process with
four Polars threads. All 18 outputs matched exactly after sorting by CIK
and fiscal year, including nulls, types and all values in 3,940 rows and
46 columns.

| Method | Median seconds | Range in seconds | Median peak RSS (MiB) |
|:---|---:|---:|---:|
| Tidy Finance | 5.432 | 5.260–5.688 | 2,414 |
| `dera_pq`, original direct reader (`before`) | 6.047 | 5.626–8.024 | 2,703 |
| `dera_pq`, early filters (`direct`) | 5.696 | 5.176–6.960 | 2,130 |

The original reader converted every requested column together. A filter
on `tag` therefore ran after Polars processed the long text values.
The selected strings could still refer to buffers containing unrelated
values. In a separate diagnostic run, the 11,036 cover-page text records
had about 0.9 MiB of visible data and referenced about 770 MiB of string
buffers. These buffer sizes describe the arrays, not total process memory.

Tidy Finance filters on raw tags before converting other fields and
writes a compact Parquet cache. The revised reader cleans `tag` and
`form` first so Polars can filter before converting the remaining
columns. That reduced the referenced string buffers for the same text
records to about 41 MiB in a diagnostic run. Both versions unpack
`num.tsv` once for the two notes queries.

The revised reader used less peak resident memory than either alternative
in every trial. Elapsed times varied more. Its median was about 5% slower
than Tidy Finance. The [original paired timings](direct_timings.csv)
predate the change to the order of operations.

## Building Parquet tables on the way to the final file

```sh
uv run --locked python benchmark.py --from-zips
```

This comparison starts with the same two cached 2024 Q1 ZIPs and an empty
intermediate directory for each run. The timer includes process startup,
extraction, intermediate writes and reads, the accounting calculations and
the final Parquet write. It excludes downloads and output validation.

The seven-table build converts all four statement tables plus `num_notes`,
`dim_notes` and `txt_notes`. The twelve-table build also converts the
remaining five notes tables. Both use `strategy="auto"` and keep every row
and column of each selected table. Tidy Finance writes a filtered cache.

The order rotated over three trials with four Polars threads per process.
All nine outputs matched a fresh Tidy Finance reference exactly after
sorting by CIK and fiscal year, including types, nulls and every value in
3,940 rows and 46 columns. Intermediate sizes cover the Parquet files
written before the final result and exclude temporary text files.

| Method | Median seconds | Range in seconds | Median peak RSS (MiB) | Intermediate Parquet (MiB) |
|:---|---:|---:|---:|---:|
| Tidy Finance | 5.932 | 5.171–5.965 | 2,293 | 10.4 |
| `dera_pq`, seven tables | 8.367 | 8.290–8.393 | 1,993 | 686.9 |
| `dera_pq`, all twelve tables | 10.730 | 10.680–11.524 | 2,029 | 863.8 |

Building only the seven required tables saved 2.36 seconds at the
median and 176.9 MiB of intermediate storage.
The [current trials](zip_timings.csv) include the revised converter and
smaller input blocks for six notes tables. In the
[earlier trials](zip_timings_previous.csv), the seven- and twelve-table
medians were 19.634 and 22.642 seconds.
The Tidy Finance median also fell from 6.229 to 5.932
seconds. These runs cannot isolate the effect of any one change.

## Reusing intermediate files

```sh
uv run --locked python benchmark.py
```

The [benchmark](benchmark.py) checks the SEC revisions for the two 2024 Q1
ZIPs against the embedded Parquet metadata. It runs each method three times
in a fresh process, rotating the order. All nine results exactly matched
the original script’s 3,940 rows and 46 columns, including types and nulls.

| Starting point | Median seconds | Range in seconds | Median peak RSS (MiB) |
|:---|---:|---:|---:|
| Tidy Finance, local ZIPs with an empty extraction cache | 5.751 | 5.705–6.947 | 2,407 |
| `dera_pq`, general-purpose Parquet tables | 2.050 | 1.943–2.182 | 1,454 |
| Tidy Finance, previously filtered cache | 1.122 | 0.962–1.166 | 510 |

The Parquet run was **2.8 times as fast as starting from ZIPs**. Reusing
the post’s filtered cache was fastest. That cache already contains the
selected facts, while the general-purpose tables support other samples.

[Raw timings](timings.csv) include process startup, input processing, accounting
rules and the final write. Downloads, initial creation of the general Parquet
repository, initial population of the filtered cache for the cached runs and
output comparisons are outside the timer. The ZIP runs each build a new
extraction cache. The operating system’s file cache was left in place. These
are local measurements with Python 3.13.11, Polars 2.2.0 and four Polars
threads. The benchmark uses POSIX `wait4` and symlinks.

## Set up another checkout

Keep `dera_pq` beside this repository. The uv environment uses
`../dera_pq/python` as an editable dependency. It needs the version with
support for `files=` and `tables=` in `update_dera()` and the shared streaming
reader in `scan_dera_zip()` and `scan_dera_sec()`.

1. Run `uv sync --locked`. Set `DATA_DIR` to your Parquet root and
   `RAW_DATA_DIR` to a ZIP cache root in an ignored `.env`. For SEC downloads
   also set `SEC_USER_AGENT` with a name and email address.
2. Run `uv run --locked python fetch.py` to get the pinned scripts and manual
   adjustments and the SEC ticker list. Add `--benchmark` to cache both
   2024 Q1 ZIPs. Subsequent analyses read local files only.
3. Check [the SEC input list](sources.csv) for the 61 statement quarters and
   69 notes periods. The sample starts in 2011 Q3 and ends in 2026 Q3.
   Notes switch from quarterly to monthly files in October 2025. Each period
   is requested explicitly to avoid overlapping files.
4. Use `subset.py` to build a separate repository. If you already have
   most tables, `prepare.py` can also read missing periods from the optional
   `supplement/` folder. The local setup links that folder to external storage.
   Runs using `subset.py` read exclusively from their chosen directory.

The ticker list can change. The copy used here has SHA-256
`5fdd938dd4f8b7252a01a4cdbb2ea2194b1902aad1965c847b509c08aa27c00b`.
The project ignores configuration, downloaded code and data, the supplemental
directory and generated Parquet files.
