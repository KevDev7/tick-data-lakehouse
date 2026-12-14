"""Synthetic Connect test. No table access, persistent objects or pipeline updates."""

import sys
from datetime import date
from decimal import Decimal as D
from math import isclose
from pathlib import Path

from databricks.connect import DatabricksSession

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines"))
from silver.intermediate import BIN_NS, quote_intervals, trades_with_quotes
from silver.rules import OPEN, CLOSE, DAY

S = 1_000_000_000
DATE = date.fromisoformat(DAY)
END = CLOSE - OPEN


def check(spark):
    assert BIN_NS == S
    quotes, trades = [], []

    def quote(symbol, offset, seq, bid="100", ask="100.02", valid=True):
        kind = "locked" if bid == ask else "crossed" if D(bid) > D(ask) else "normal"
        quotes.append(
            (DATE, symbol, OPEN + offset, seq, D(bid), D(ask), 1, 2, kind, valid)
        )

    def trade(symbol, offset, price="100", eligible=True):
        key = len(trades) + 1
        trades.append(
            (
                DATE,
                symbol,
                OPEN + offset,
                key,
                str(key),
                1,
                0,
                D(price),
                D("0.5"),
                eligible,
            )
        )
        return str(key)

    quote("X", -1, 1, valid=False)
    quote("X", 0, 2)
    quote("X", 10 * S, 4, "101", "100", False)
    quote("X", 10 * S, 3)  # lower sequence arrives last in the fixture
    quote("X", 40 * S, 5, ask="100.04")
    quote("X", 60 * S, 6, valid=False)  # non-firm even with normal prices
    quote("X", 70 * S, 7, ask="100")
    quote("X", END, 8, valid=False)
    quote("PRE", -1, 1, valid=False)
    quote("SPARSE", S, 1, ask="100.000001")
    quote("ONLYQ", END - 1, 1, valid=False)
    for i in range(100):
        quote("DENSE", S - 50 + i, i + 1, valid=i % 3 != 0)
        trade("DENSE", S - 50 + i)
    trade("DENSE", S + 50)
    trade("PRE", 1)
    trade("ONLYT", 2)
    trade("SPARSE", S - 1)
    old = trade("SPARSE", END - 1)
    trade("X", 0)
    bid = trade("X", 1)
    ask = trade("X", 1, "100.02")
    inside = trade("X", 10 * S - 1, "100.01")
    trade("X", 10 * S)
    trade("X", 10 * S + 1)
    trade("X", 40 * S + 1)
    trade("X", 65 * S)
    locked = trade("X", 70 * S + 1)
    away = trade("X", END - 1, "99")
    trade("X", END, eligible=False)
    trade("X", 5, eligible=False)
    buckets = {}
    for bp, label in [(2, "[2,5)"), (5, "[5,10)"), (10, "[10,20)"), (20, "[20,inf)")]:
        symbol = f"B{bp}"
        half = D(bp) / 200
        quote(symbol, 0, 1, str(100 - half), str(100 + half))
        buckets[trade(symbol, 1)] = label

    q = spark.createDataFrame(
        quotes,
        """trading_date date, ticker string, sip_timestamp long,
        sequence_number long, bid_price decimal(18,6), ask_price decimal(18,6),
        bid_size long, ask_size long, quote_type string, is_eligible boolean""",
    )
    t = spark.createDataFrame(
        trades,
        """trading_date date, ticker string, sip_timestamp long,
        sequence_number long, id string, exchange int, trf_id int, price decimal(18,6),
        size decimal(18,6), is_trade_quote_eligible boolean""",
    )
    intervals = quote_intervals(q)
    results = trades_with_quotes(t, intervals)
    assert len(intervals.columns) == 16 and len(results.columns) == 25
    for frame, names in [
        (intervals, ["quote_start_ns", "quote_end_ns", "quote_duration_ns"]),
        (results, ["trade_timestamp_ns", "quote_age_ns", "quote_timestamp_ns"]),
    ]:
        assert all(dict(frame.dtypes)[name] == "bigint" for name in names)
    states = intervals.collect()
    assert len(states) == len({(x[1], x[2]) for x in quotes if OPEN <= x[2] < CLOSE})
    symbols = {x[1] for x in trades + quotes}
    for symbol in symbols:
        rows = sorted(
            (r for r in states if r.ticker == symbol), key=lambda r: r.quote_start_ns
        )
        gap = rows[0].quote_start_ns - OPEN if rows else END
        assert (gap == END) == (symbol in ("PRE", "ONLYT"))
        assert not rows or rows[-1].quote_end_ns == CLOSE
        assert all(a.quote_end_ns == b.quote_start_ns for a, b in zip(rows, rows[1:]))
        assert gap + sum(r.quote_duration_ns for r in rows) == END
        for r in rows:
            assert (
                OPEN
                <= r.quote_start_ns
                == r.quote_timestamp_ns
                < r.quote_end_ns
                <= CLOSE
            )
            assert r.quote_duration_ns == r.quote_end_ns - r.quote_start_ns
            assert (r.quote_midpoint is not None) == r.is_eligible
    minute = [
        r
        for r in states
        if r.ticker == "X" and r.quote_start_ns < OPEN + 60 * S and r.is_eligible
    ]
    assert sum(r.quote_duration_ns for r in minute) == 30 * S
    assert sum(r.quote_duration_ns * r.bid_ask_spread for r in minute) == S

    # Independent ordered stream. Quotes precede tied trades only to expose ambiguity.
    expected = {}
    for symbol in symbols:
        events = [
            (x[2], 0, x[3], x)
            for x in quotes
            if x[1] == symbol and OPEN <= x[2] < CLOSE
        ]
        events += [(x[2], 1, x[3], x) for x in trades if x[1] == symbol and x[-1]]
        last = None
        for ns, kind, seq, row in sorted(events):
            if kind == 0:
                last = row
                continue
            if last is None:
                expected[row[4]] = ("no_preceding_state", None, None)
            else:
                status = (
                    "ambiguous_ordering"
                    if ns == last[2]
                    else "matched"
                    if last[-1]
                    else "invalid_state"
                )
                expected[row[4]] = (status, last[3], ns - last[2])
    out = results.collect()
    actual = {r.trade_id: r for r in out}
    assert len(out) == len(actual) == len(expected) and actual.keys() == expected.keys()
    for key, r in actual.items():
        assert (r.match_status, r.quote_sequence_number, r.quote_age_ns) == expected[
            key
        ], r
        assert r.is_matched == (r.match_status == "matched")
        if r.is_matched:
            assert r.trade_timestamp_ns > r.quote_timestamp_ns and r.quote_age_ns > 0
        for field in (
            "bid_price",
            "ask_price",
            "bid_size",
            "ask_size",
            "prevailing_spread",
            "quote_midpoint",
            "relative_spread_bps",
            "absolute_midpoint_deviation",
            "absolute_midpoint_deviation_bps",
            "price_classification",
            "spread_range",
        ):
            assert (r[field] is not None) == r.is_matched, (key, field)
    for key, label in zip(
        [bid, ask, inside, locked, away],
        ["at_bid", "at_ask", "inside_spread", "at_locked_price", "outside_spread"],
    ):
        assert actual[key].price_classification == label
    assert actual[old].quote_midpoint == D("100.0000005")
    assert actual[old].absolute_midpoint_deviation == D("0.0000005")
    assert (
        actual[locked].spread_range == "[0,2)"
        and actual[locked].relative_spread_bps == 0
    )
    assert isclose(actual[bid].absolute_midpoint_deviation_bps, 100 / 100.01)
    assert isclose(actual[bid].relative_spread_bps, 200 / 100.01)
    assert all(actual[k].spread_range == v for k, v in buckets.items())
    print(
        len(symbols),
        "symbols,",
        len(states),
        "intervals,",
        len(out),
        "candidate trades passed",
    )


if __name__ == "__main__":
    session = (
        DatabricksSession.builder.serverless()
        .profile("tick-data-lakehouse")
        .getOrCreate()
    )
    try:
        check(session)
    finally:
        session.stop()
        print("Spark stopped")
