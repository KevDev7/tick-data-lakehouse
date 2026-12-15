"""Gold transformations for the approved sessions."""

from pyspark.sql import Window, functions as F

from silver.rules import CLOSE, OPEN, session_time

KEY = ["trading_date", "ticker"]
MINUTE = 60_000_000_000
MKEY = KEY + ["_minute"]
CLASSES = ("at_bid", "at_ask", "inside_spread", "outside_spread", "at_locked_price")
BANDS = ("[0,2)", "[2,5)", "[5,10)", "[10,20)", "[20,inf)")
COMPONENTS = {
    "trade_count": "bigint",
    "trading_volume": "decimal(30,6)",
    "dollar_volume": "decimal(38,12)",
    "valid_quote_duration_ns": "bigint",
    "spread_duration_sum": "decimal(38,7)",
    "relative_spread_duration_sum": "double",
    "bid_size_duration_sum": "decimal(38,0)",
    "ask_size_duration_sum": "decimal(38,0)",
}
c = F.col


def ratio(numerator, denominator, factor=1.0):
    return F.when(
        c(denominator) > 0,
        c(numerator).cast("double") * factor / c(denominator).cast("double"),
    )


def price_ratio(numerator, denominator, scale):
    """Round nonnegative ratios once to 8 places, even for large decimal sums.

    Scale before integral division. The remainder decides half-up rounding.
    Direct DECIMAL(38,12) division can lose the last two output places.
    Phase 8 bounds support 21 integral digits for spread-time, 16 for USD.
    """
    value = f"cast({numerator} as decimal(28,{scale}))"
    units = f"({value} * cast(100000000 as decimal(9,0)))"
    den = f"nullif({denominator}, 0)"
    rounded = F.expr(f"({units} div {den}) + if(({units} % {den}) * 2 >= {den}, 1, 0)")
    return (rounded.cast("decimal(24,0)") * F.expr("0.00000001BD")).cast(
        "decimal(24,8)"
    )


def market_measures(rows):
    valid = "valid_quote_duration_ns"
    return rows.withColumns(
        {
            "vwap": price_ratio("dollar_volume", "trading_volume", 12),
            "avg_spread": price_ratio("spread_duration_sum", valid, 7),
            "avg_relative_spread_bps": ratio("relative_spread_duration_sum", valid),
            "avg_bid_size": ratio("bid_size_duration_sum", valid),
            "avg_ask_size": ratio("ask_size_duration_sum", valid),
            "valid_quote_coverage_pct": ratio(valid, "session_duration_ns", 100.0),
        }
    )


def minute_start(ns):
    return ns - F.pmod(ns, F.lit(MINUTE))


def minute_liquidity(intervals):
    # Clip before enumerating only the minutes touched by each usable [start,end).
    starts = F.greatest(c("quote_start_ns"), session_time(OPEN))
    ends = F.least(c("quote_end_ns"), session_time(CLOSE))
    pieces = (
        intervals.where(c("is_eligible") & (ends > starts))
        .withColumn(
            "_minute",
            F.explode(
                F.sequence(
                    minute_start(starts),
                    ends - 1,
                    F.lit(MINUTE),
                )
            ),
        )
        .withColumn(
            "_ns",
            F.least(ends, c("_minute") + MINUTE) - F.greatest(starts, c("_minute")),
        )
    )
    # Overlap <= 60,000,000,000 ns. Cast before multiplying to avoid BIGINT overflow.
    duration = c("_ns").cast("decimal(11,0)")
    return pieces.groupBy(*MKEY).agg(
        F.sum("_ns").alias("valid_quote_duration_ns"),
        F.sum(c("bid_ask_spread") * duration).alias("spread_duration_sum"),
        F.sum(c("relative_spread_bps") * c("_ns")).alias(
            "relative_spread_duration_sum"
        ),
        *[
            F.sum(c(side + "_size").cast("decimal(19,0)") * duration).alias(
                side + "_size_duration_sum"
            )
            for side in ("bid", "ask")
        ],
    )


def intraday(trades, quotes, intervals):
    universe = trades.select(*KEY).unionByName(quotes.select(*KEY)).distinct()
    grid = universe.withColumn(
        "_minute",
        F.explode(
            F.sequence(session_time(OPEN), session_time(CLOSE) - 1, F.lit(MINUTE))
        ),
    ).withColumn(
        "session_duration_ns",
        F.least(F.lit(MINUTE), session_time(CLOSE) - c("_minute")),
    )
    activity = (
        trades.where(c("is_volume_eligible"))
        .withColumn("_minute", minute_start(c("sip_timestamp")))
        .groupBy(*MKEY)
        .agg(
            F.count("*").alias("trade_count"),
            F.sum("size").alias("trading_volume"),
            F.sum("dollar_value").alias("dollar_volume"),
        )
    )
    data = grid.join(activity, MKEY, "left").join(
        minute_liquidity(intervals), MKEY, "left"
    )
    data = data.withColumns(
        {
            name: F.coalesce(c(name), F.lit(0)).cast(dtype)
            for name, dtype in COMPONENTS.items()
        }
    )
    data = market_measures(data)
    clock = Window.partitionBy(*KEY).orderBy("_minute")
    five = clock.rowsBetween(-4, 0)
    fifteen = clock.rowsBetween(-14, 0)
    # Use component ratios before the serving VWAP is rounded. Missing prices break returns.
    data = data.withColumn(
        "_price", ratio("dollar_volume", "trading_volume")
    ).withColumn("_prev", F.lag("_price").over(clock))
    data = data.withColumn(
        "_return",
        F.when((c("_price") > 0) & (c("_prev") > 0), F.log(c("_price") / c("_prev"))),
    )
    return data.withColumns(
        {
            "minute_start": F.expr("timestamp_micros(_minute div 1000)"),
            "rolling_volume": F.when(
                F.count("*").over(five) == 5,
                F.sum("trading_volume").over(five).cast("decimal(30,6)"),
            ),
            "rolling_volatility": F.when(
                F.count("_return").over(fifteen) == 15,
                F.stddev_samp("_return").over(fifteen),
            ),
        }
    ).drop("_minute", "_price", "_prev", "_return")


def daily(minutes):
    totals = minutes.groupBy(*KEY).agg(
        *[F.sum(name).cast(dtype).alias(name) for name, dtype in COMPONENTS.items()],
        F.sum("session_duration_ns").alias("session_duration_ns"),
    )
    # The project week has consecutive full trading days. Do not bridge missing tickers.
    market = market_measures(totals)
    previous = market.select(
        "ticker",
        F.date_add("trading_date", 1).alias("trading_date"),
        c("trading_volume").alias("_prior_volume"),
        c("avg_relative_spread_bps").alias("_prior_spread"),
    )
    return (
        market.join(previous, KEY, "left")
        .withColumns(
            {
                "volume_change_pct": F.when(
                    c("_prior_volume") > 0,
                    (c("trading_volume") - c("_prior_volume")).cast("double")
                    * 100.0
                    / c("_prior_volume").cast("double"),
                ),
                "relative_spread_change_bps": c("avg_relative_spread_bps")
                - c("_prior_spread"),
            }
        )
        .drop("_prior_volume", "_prior_spread")
    )


def comparisons(events, market):
    # Silver guarantees null measures on unmatched rows. Keep additive components.
    matched = "matched_trade_count"
    eligible = "eligible_trade_count"
    sums = (
        "prevailing_spread",
        "relative_spread_bps",
        "absolute_midpoint_deviation",
        "absolute_midpoint_deviation_bps",
    )
    totals = events.groupBy(*KEY).agg(
        F.count("*").alias(eligible),
        F.count_if("is_matched").alias(matched),
        F.sum(F.when(c("is_matched"), c("trade_size")))
        .cast("decimal(30,6)")
        .alias("matched_volume"),
        *[
            F.count_if(c("price_classification") == label).alias(label + "_count")
            for label in CLASSES
        ],
        *[F.sum(name).alias(name + "_sum") for name in sums],
    )
    counts = market.select(*KEY).join(totals, KEY, "left").fillna(0)
    counts = counts.withColumn("unmatched_trade_count", c(eligible) - c(matched))
    measures = {
        "match_rate_pct": ratio(matched, eligible, 100),
        "unmatched_rate_pct": ratio("unmatched_trade_count", eligible, 100),
    }
    for label in CLASSES:
        measures[label + "_pct"] = ratio(label + "_count", matched, 100)
    for name in sums:
        total = name + "_sum"
        if name.endswith("_bps"):
            measures["avg_" + name] = ratio(total, matched)
        else:
            measures["avg_" + name] = price_ratio(total, matched, 7)
    return counts.withColumns(measures)


def band_order():
    """Map each spread label to its one-based position on the dashboard."""
    pairs = []
    for position, label in enumerate(BANDS, 1):
        pairs.extend([F.lit(label), F.lit(position)])
    return F.create_map(*pairs)


def spread_ranges(events):
    ordering = band_order()
    totals = (
        events.where(c("is_matched"))
        .groupBy(*KEY, "spread_range")
        .agg(
            F.count("*").alias("trade_count"),
            F.sum("trade_size").cast("decimal(30,6)").alias("trading_volume"),
        )
    )
    return totals.withColumns(
        {
            "spread_range_sort": ordering[c("spread_range")],
            "avg_trade_size": price_ratio("trading_volume", "trade_count", 6),
        }
    )
