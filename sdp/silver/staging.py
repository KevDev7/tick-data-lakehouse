"""Pure Spark transformations. Every Bronze report survives in staging."""

from pyspark.sql import functions as F
from pyspark.sql.functions import col as c

from silver import rules as R
from silver.quality import FAMILY, mark_events

COMMON = [
    "ticker",
    "source_file_version",
    "trading_session",
    "trading_date",
    "event_timestamp",
    "participant_timestamp",
    "sip_timestamp",
    "trf_timestamp",
    "sequence_number",
    "tape",
    "conditions",
    "is_duplicate",
    "exclusion_reasons",
]
LONGS = ["participant_timestamp", "sip_timestamp", "trf_timestamp", "sequence_number"]


def reason(predicate, label):
    return F.when(predicate, F.lit(label))


def codes(name):
    return F.expr(f"transform(split({name}, ','), token -> try_cast(trim(token) AS INT))")


def key(name):
    return F.coalesce(F.array_join(F.array_sort(c(name)), ",", "?"), F.lit(""))


def typed(rows, feed, repeated_keys):
    trades = feed == "trades"
    longs = LONGS + ([] if trades else ["bid_size", "ask_size"])
    ints = ["tape"] + (
        ["exchange", "correction", "trf_id"] if trades else ["bid_exchange", "ask_exchange"]
    )
    decimals = ["price", "size"] if trades else ["bid_price", "ask_price"]
    fields = {name: F.expr(f"try_cast({name} AS BIGINT)") for name in longs}
    fields.update({name: F.expr(f"try_cast({name} AS INT)") for name in ints})
    for name in decimals:
        # A successful decimal cast can silently round a seventh fractional digit.
        fields[name] = F.when(
            c(name).rlike(r"^[+-]?[0-9]+([.][0-9]{1,6})?$"), F.expr(f"try_cast({name} AS DECIMAL(18,6))")
        )
    fields["conditions"] = codes("conditions")
    if not trades:
        fields["indicators"] = codes("indicators")
    df = mark_events(rows, feed, repeated_keys).withColumns(fields)
    sip = c("sip_timestamp")
    in_day = sip.between(R.session_time(R.DAY_START), R.session_time(R.DAY_END) - 1)
    session = (
        F.when(~F.coalesce(in_day, F.lit(False)), "invalid")
        .when(sip < R.session_time(R.OPEN), "pre")
        .when(sip < R.session_time(R.CLOSE), "regular")
        .otherwise("post")
    )
    issues = [
        reason(c("ticker").isNull() | (F.trim("ticker") == ""), "invalid_ticker"),
        reason(R.session_time(R.OPEN).isNull(), "unexpected_date"),
        reason(c("source_file_version").isNull(), "missing_revision"),
        reason(c("_corrupt_record").isNotNull(), "corrupt_record"),
        reason(c("_rescued_data").isNotNull(), "rescued_data"),
        reason(c("is_duplicate"), "duplicate"),
        reason(c("_conflict"), "event_key_conflict"),
        reason(~in_day, "sip_outside_date"),
        reason(~c("tape").isin(1, 2, 3), "unknown_tape"),
        *[reason(c(name).isNull(), "invalid_" + name) for name in longs + ints + decimals],
    ]
    return df.withColumns(
        {
            "trading_session": session,
            "event_timestamp": F.when(in_day, F.expr("timestamp_micros(sip_timestamp DIV 1000)")),
            "_issues": F.array_compact(F.array(*issues)),
        }
    )


def reconcile(df):
    # Aggregate only narrow columns and join back the exceptional families.
    # Exclude confirmed redundant copies from the family decision, never from output.
    report = F.struct("sip_timestamp", "correction", "tape", "sequence_number")
    families = (
        df.where(~c("is_duplicate"))
        .groupBy(*FAMILY)
        .agg(F.count("*").alias("_n"), F.min(report).alias("_first"), F.max(report).alias("_last"))
        .where("_n > 1 OR _first.correction <> 0 OR _first.correction IS NULL")
    )
    joined = df.join(families, FAMILY, "left")
    return joined.withColumn("correction_status", correction_status())


def correction_status():
    """Classify a report from the earliest and latest members of its family."""
    a, b = c("_first"), c("_last")
    pair = (
        (c("_n") == 2)
        & (a.sip_timestamp < b.sip_timestamp)
        & (a.tape == b.tape)
        & a.tape.isin(1, 2, 3)
        & (a.sequence_number == b.sequence_number)
    )
    bad_key = (
        c("id").isNull()
        | (F.trim("id") == "")
        | c("exchange").isNull()
        | c("trf_id").isNull()
        | c("ticker").isNull()
        | c("source_file_version").isNull()
    )
    status = F.when(bad_key, "unresolved").when(c("_n").isNull() & (c("correction") == 0), "ordinary")
    for (first, last), (start, end) in R.PAIRS.items():
        status = status.when(
            pair & (a.correction == first) & (b.correction == last),
            F.when(c("correction") == first, start).otherwise(end),
        )
    return status.otherwise("unresolved")


def has_any(conditions, codes):
    """A missing code list has no matches."""
    allowed = F.array(*[F.lit(code) for code in codes])
    return F.coalesce(F.arrays_overlap(conditions, allowed), F.lit(False))


def stage_trades(rows, repeated_keys=None):
    df = reconcile(typed(rows, "trades", repeated_keys))
    cond = F.coalesce(c("conditions"), F.array().cast("array<int>"))
    known = F.forall(cond, lambda x: x.isNotNull() & x.isin(*R.TRADES))
    comparable = F.forall(cond, lambda x: x.isNotNull() & x.isin(*R.COMPARISON_CODES))
    valid = (
        c("ticker").isNotNull()
        & (F.trim("ticker") != "")
        & (c("trading_session") != "invalid")
        & (c("price") > 0)
        & (c("size") > 0)
    )
    status = c("correction_status")
    issues = F.array_compact(
        F.array(
            reason(c("price") <= 0, "nonpositive_price"),
            reason(c("size") <= 0, "nonpositive_size"),
            reason(c("trading_session") != "regular", "outside_session"),
            reason(~known, "unknown_trade_condition"),
            reason(has_any(cond, R.OFFICIAL_CODES), "official_price"),
            reason(has_any(cond, R.EXTENDED_CODES), "extended_report"),
            reason(has_any(cond, R.CLOSING_CODES), "closing_print"),
            reason(has_any(cond, [17]) & has_any(cond, [18]), "conflicting_auction"),
            F.when(~status.isin("ordinary", "corrected"), status),
        )
    )
    df = df.withColumns(
        {
            "_volume_issues": F.concat(c("_issues"), issues),
            "is_valid_trade": F.coalesce(valid, F.lit(False)),
            "dollar_value": (c("price") * c("size")).cast("decimal(37,12)"),
        }
    ).withColumn("is_volume_eligible", F.size("_volume_issues") == 0)
    comparison = (status == "ordinary") & comparable
    return df.withColumns(
        {
            "is_trade_quote_eligible": c("is_volume_eligible") & comparison,
            "exclusion_reasons": F.concat(
                c("_volume_issues"),
                F.array_compact(
                    F.array(reason(c("is_volume_eligible") & ~comparison, "comparison_excluded"))
                ),
            ),
        }
    ).select(
        *COMMON,
        "id",
        "correction_status",
        "price",
        "size",
        "exchange",
        "correction",
        "trf_id",
        "dollar_value",
        "is_valid_trade",
        "is_volume_eligible",
        "is_trade_quote_eligible",
    )


def stage_quotes(rows, repeated_keys=None):
    df = typed(rows, "quotes", repeated_keys)
    two_sided = (c("bid_price") > 0) & (c("ask_price") > 0) & (c("bid_size") > 0) & (c("ask_size") > 0)
    state = (
        F.when(~F.coalesce(two_sided, F.lit(False)), "incomplete")
        .when(c("bid_price") > c("ask_price"), "crossed")
        .when(c("bid_price") == c("ask_price"), "locked")
        .otherwise("normal")
    )
    cond, ind = key("conditions"), key("indicators")
    issues = F.array_compact(
        F.array(
            reason(c("trading_session") != "regular", "outside_session"),
            F.when(state.isin("incomplete", "crossed"), state),
            F.when(~cond.isin(*R.KNOWN_QUOTES), "unknown_quote_condition").when(
                ~cond.isin(*R.ALLOWED_QUOTES), "excluded_quote_condition"
            ),
            F.when(~ind.isin(*R.KNOWN_INDICATORS), "unknown_indicator").when(
                ~ind.isin(*R.ALLOWED_INDICATORS), "outside_band"
            ),
        )
    )
    df = df.withColumns(
        {
            "quote_type": state,
            "is_two_sided": state != "incomplete",
            "is_at_band": ind.isin("5", "6"),
            "exclusion_reasons": F.concat(c("_issues"), issues),
        }
    )
    return df.withColumn("is_eligible", F.size("exclusion_reasons") == 0).select(
        *COMMON,
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "bid_exchange",
        "ask_exchange",
        "indicators",
        "quote_type",
        "is_two_sided",
        "is_at_band",
        "is_eligible",
    )
