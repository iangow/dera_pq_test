"""Tidy Finance input selection on typed DERA tables."""

from pathlib import Path

import dera_pq as dp
import polars as pl

from upstream import prepare_sec_financials as tf


def load(table, period):
    # A separate directory can supply periods missing from the main collection.
    try:
        return dp.load_dera(table, period)
    except FileNotFoundError:
        if not Path("supplement").is_dir():
            raise
        return dp.load_dera(table, period, data_dir="supplement")


def _collect(*queries, engine):
    """Let Polars run independent ZIP scans together."""
    if engine == "streaming":
        return pl.collect_all(queries, engine=engine)
    return [q.collect(engine=engine) for q in queries]


def statements(period, *, load=load, engine="auto"):
    """Restrict each table to the same quarter before joining on accession."""
    sub = (
        load("sub", period)
        .filter(pl.col("form") == "10-K")
        .select(
            "adsh", "cik", "sic", "name", "form", "period", "filed", "instance"
        )
        .collect(engine=engine)
    )
    parts = {
        tag.split("[")[0]
        for tags in tf.FIRM_TAGS.values()
        for tag in tf.concepts(tags)
        if "[" in tag
    }
    debt = tf.concepts({k: tf.TAGS[k] for k in tf.DEBT_ITEMS})
    tag, segments = pl.col("tag"), pl.col("segments")
    num = (
        load("num", period)
        .filter(pl.col("qtrs").is_in([0, 4]), pl.col("coreg").is_null())
        .join(sub.lazy().select("adsh", "cik", "period"), on="adsh")
        .filter(
            pl.col("ddate") == pl.col("period"),
            segments.is_null()
            | tag.is_in(tf.SHARE_TAGS)
            | (tag.is_in(list(debt)) & segments.str.contains(tf.DEBT_PARTS))
            | (
                tag.is_in(list(parts))
                & pl.col("cik").is_in(list(tf.FIRM_TAGS))
            ),
        )
        .select("adsh", "tag", "version", "qtrs", "uom", "segments", "value")
        .drop_nulls("value")
    )
    pre = (
        load("pre", period)
        .filter(
            pl.col("stmt").is_in(["IS", "BS", "CF", "CI"]), ~pl.col("inpth")
        )
        .join(sub.lazy(), on="adsh", how="semi")
        .select("adsh", "stmt", "line", "tag", "version", "plabel")
    )
    num, pre = _collect(num, pre, engine=engine)
    tag = (
        load("tag", period)
        .select("tag", "version", "crdr")
        .join(num.lazy(), on=["tag", "version"], how="semi")
        .collect(engine=engine)
    )
    # The upstream filing selector parses two raw SEC dates.
    sub = sub.with_columns(pl.col("period", "filed").dt.strftime("%Y%m%d"))
    return {"sub": sub, "num": num, "pre": pre, "tag": tag}


def note_tags():
    tags = tf.concepts({k: tf.TAGS[k] for k in tf.NOTE_ITEMS})
    tags |= set(tf.NOTE_TAGS) | tf.concepts(
        {k: [tuple(v)] for k, v in tf.HIDDEN_COSTS.items()}
    )
    for firm in tf.FIRM_TAGS.values():
        tags |= tf.concepts(
            {k: v for k, v in firm.items() if k in tf.NOTE_ITEMS}
        )
    return sorted({tag.split("[")[0] for tag in tags})


def notes_and_cover(
    period, filings, *, load=load, engine="auto", single_pass=True
):
    """Read numeric facts and cover-page items together, once per period."""
    tags = note_tags()
    leases = list(tf.LEASE_LOCATIONS)
    shares = "EntityCommonStockSharesOutstanding"
    tag = pl.col("tag")
    current = pl.col("ddate") == pl.col("period")
    lease = tag.is_in(leases) & current
    # The shares on a cover page can have a later date than the balance sheet.
    numeric = (
        load("num_notes", period)
        .filter(tag.is_in(tags + leases + [shares]))
        .join(filings, on="adsh")
        .select(
            "adsh",
            "tag",
            "dimh",
            "uom",
            "value",
            fact=(
                tag.is_in(tags)
                & pl.col("qtrs").is_in([0, 4])
                & pl.col("coreg").is_null()
                & current
                & pl.col("value").is_not_null()
            ),
            cover=(tag == shares) | lease,
        )
    )
    identifiers = ["TradingSymbol", "Security12bTitle"]
    text = (
        load("txt_notes", period)
        .filter(tag.is_in(identifiers + leases))
        .join(filings, on="adsh")
        .filter(tag.is_in(identifiers) | lease)
        .select("adsh", "tag", "dimh", "value")
    )
    if single_pass:
        # Share just the selected numeric rows between facts and covers.
        numeric, text = _collect(
            numeric.filter(pl.col("fact") | pl.col("cover")),
            text,
            engine=engine,
        )
        numeric = numeric.lazy()
    else:
        text = text.collect(engine=engine)

    # Dimension hashes are local to the source period.
    facts = (
        numeric.filter("fact")
        .join(
            load("dim_notes", period).select(
                dimh="dimhash", segments="segments"
            ),
            on="dimh",
            how="left",
        )
        .select("adsh", "tag", "uom", "segments", "value")
        .collect(engine=engine)
    )
    numeric_cover = (
        numeric.filter("cover")
        .select("adsh", "tag", "dimh", pl.col("value").cast(pl.String))
        .collect(engine=engine)
    )
    return facts, pl.concat([numeric_cover, text]).unique()
