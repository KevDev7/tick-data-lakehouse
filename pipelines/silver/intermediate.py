"""Session states and report-time comparisons for the accepted November 30 inputs."""

from pyspark.sql import Window, functions as F

from silver import rules as R

BIN_NS = 1_000_000_000  # One second. All three range operands are BIGINT nanoseconds.
KEY = ["trading_date", "ticker"]
c = F.col


def basis_points(amount):
    return amount.cast("double") * 10_000 / c("quote_midpoint").cast("double")


def quote_intervals(quotes):
    # Phase 4 verified quote sequence uniqueness for this snapshot. Never remove
    # invalid states before lead. Only the last sequence at an instant has duration.
    order = Window.partitionBy(*KEY).orderBy("sip_timestamp", "sequence_number")
    ns = c("sip_timestamp")
    usable = c("is_eligible")
    bid, ask = c("bid_price"), c("ask_price")
    return (
        quotes.where((c("trading_date") == R.DAY) & (ns >= R.OPEN) & (ns < R.CLOSE))
        .select(
            *KEY,
            ns.alias("quote_timestamp_ns"),
            c("sequence_number").alias("quote_sequence_number"),
            ns.alias("quote_start_ns"),
            F.lead(ns, 1, R.CLOSE).over(order).alias("quote_end_ns"),
            "bid_price",
            "ask_price",
            "bid_size",
            "ask_size",
            "quote_type",
            "is_eligible",
            F.when(usable, ask - bid).cast("decimal(20,7)").alias("bid_ask_spread"),
            F.when(usable, (ask + bid) / 2)
            .cast("decimal(20,7)")
            .alias("quote_midpoint"),
        )
        .where(c("quote_end_ns") > c("quote_start_ns"))
        .withColumns(
            {
                "quote_duration_ns": c("quote_end_ns") - c("quote_start_ns"),
                "relative_spread_bps": basis_points(c("bid_ask_spread")),
            }
        )
    )


def trades_with_quotes(trades, intervals):
    points = trades.where(
        (c("trading_date") == R.DAY) & c("is_trade_quote_eligible")
    ).select(
        *KEY,
        *[
            c(name).alias("trade_" + name)
            for name in ("id", "exchange", "trf_id", "sequence_number", "price", "size")
        ],
        c("sip_timestamp").alias("trade_timestamp_ns"),
    )
    t = points.hint("range_join", BIN_NS).alias("t")
    q = intervals.alias("q")
    ns = c("t.trade_timestamp_ns")
    joined = t.join(
        q,
        (c("t.ticker") == c("q.ticker"))
        & (c("t.trading_date") == c("q.trading_date"))
        & (ns >= c("q.quote_start_ns"))
        & (ns < c("q.quote_end_ns")),
        "left",
    )
    # A cross-feed tie is unresolved even if the new state is invalid.
    status = (
        F.when(c("quote_timestamp_ns").isNull(), "no_preceding_state")
        .when(ns == c("quote_timestamp_ns"), "ambiguous_ordering")
        .when(c("is_eligible"), "matched")
        .otherwise("invalid_state")
    )
    states = joined.select(
        "t.*",
        "quote_timestamp_ns",
        "quote_sequence_number",
        (ns - c("quote_timestamp_ns")).alias("quote_age_ns"),
        status.alias("match_status"),
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        c("bid_ask_spread").alias("prevailing_spread"),
        "quote_midpoint",
        "relative_spread_bps",
    )
    matched = c("match_status") == "matched"
    price, bid, ask = c("trade_price"), c("bid_price"), c("ask_price")
    deviation = F.abs(price - c("quote_midpoint")).cast("decimal(20,7)")
    classification = (
        F.when((bid == ask) & (price == bid), "at_locked_price")
        .when(price == bid, "at_bid")
        .when(price == ask, "at_ask")
        .when((price > bid) & (price < ask), "inside_spread")
        .otherwise("outside_spread")
    )
    # Compare decimal cross-products to avoid floating-point drift at bucket edges.
    scaled = c("prevailing_spread") * 10_000
    mid = c("quote_midpoint")
    bucket = (
        F.when(scaled < 2 * mid, "[0,2)")
        .when(scaled < 5 * mid, "[2,5)")
        .when(scaled < 10 * mid, "[5,10)")
        .when(scaled < 20 * mid, "[10,20)")
        .otherwise("[20,inf)")
    )
    measures = (
        "bid_price",
        "ask_price",
        "bid_size",
        "ask_size",
        "prevailing_spread",
        "quote_midpoint",
        "relative_spread_bps",
    )
    return states.withColumns(
        {
            **{name: F.when(matched, c(name)) for name in measures},
            "is_matched": matched,
            "absolute_midpoint_deviation": F.when(matched, deviation),
            "absolute_midpoint_deviation_bps": F.when(matched, basis_points(deviation)),
            "price_classification": F.when(matched, classification),
            "spread_range": F.when(matched, bucket),
        }
    )
