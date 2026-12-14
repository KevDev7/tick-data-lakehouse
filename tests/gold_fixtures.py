"""Synthetic Phase 8 integration checks via Connect. No table reads or writes."""

import random
import sys
from datetime import date
from decimal import Decimal as D, localcontext, ROUND_HALF_UP
from math import isclose, log
from pathlib import Path
from statistics import stdev

from databricks.connect import DatabricksSession
from pyspark.sql import functions as F

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines"))
from gold import metrics as M
from silver.rules import OPEN, CLOSE, DAY

DAY_KEY = date.fromisoformat(DAY)
S = 1_000_000_000
MIN = M.MINUTE


def test_precision(s):
    with localcontext() as ctx:
        ctx.prec = 60
        rng = random.Random(42)
        data = [
            (
                D("815654724835.553783959927"),
                D("15551964899.435016"),
                D("22517184000000000000.0000000"),
                23400000000000,
            ),
            (D("0.000000000001"), D(".000001"), D(".0000001"), 1),
            (D(0), D(0), D(0), 0),
            (D("1.000000005"), D(1), D("1.0000001"), 20),
        ]
        for i in range(1000):
            data.append(
                (
                    D(rng.randrange(10**24)) / 10**12,
                    D(rng.randrange(10**16)) / 10**6,
                    D(rng.randrange(10**27)) / 10**7,
                    rng.randrange(1, 23400000000000),
                )
            )
        df = s.createDataFrame(
            data, "d decimal(38,12),v decimal(30,6),x decimal(38,7),n long"
        ).withColumns(
            {"a": M.price_ratio("d", "v", 12), "b": M.price_ratio("x", "n", 7)}
        )
        print(df.schema.simpleString())
        for r in df.collect():
            for a, b, value in [(r.d, r.v, r.a), (r.x, r.n, r.b)]:
                target = (
                    (a / b).quantize(D(".00000001"), rounding=ROUND_HALF_UP)
                    if b
                    else None
                )
                assert value == target, (r, value, target)
        print("Precision ratios passed", 2 * len(data))


def test_market(spark):
    trades = []

    def trade(symbol, offset, size, price, eligible=True):
        trades.append(
            (DAY_KEY, symbol, OPEN + offset, D(size), D(price) * D(size), eligible)
        )

    trade("X", 0, 10, 100)
    trade("X", MIN, 90, 110)
    trade("X", MIN + 1, 12, 200, False)
    trade("T", CLOSE - OPEN - 1, "0.000001", "0.0002")
    trade("H", 0, 199, 1)
    trade("H", 1, 1, "1.000001")
    for i in range(33):
        if i != 16:
            trade("R", i * MIN, 1, 100 + i)
    for i, x in enumerate([100, 50, 0, 0, 200, 300]):
        if x:
            trade("V", i * MIN, x, 10)
    t = spark.createDataFrame(
        trades,
        "trading_date date,ticker string,sip_timestamp long,size decimal(18,6),dollar_value decimal(37,12),is_volume_eligible boolean",
    )
    q = spark.createDataFrame(
        [(DAY_KEY, x) for x in ("X", "Q", "N")], "trading_date date,ticker string"
    )
    intervals = []

    def interval(x, start, end, spread, bps, size):
        intervals.append(
            (
                DAY_KEY,
                x,
                OPEN + start,
                OPEN + end,
                spread is not None,
                D(spread) if spread is not None else None,
                bps,
                size,
                size * 2,
            )
        )

    interval("X", 0, 10 * S, "0.02", 2.0, 10)
    interval("X", 10 * S, 40 * S, None, None, 20)
    interval("X", 40 * S, 2 * MIN, "0.04", 6.0, 40)
    interval("X", 2 * MIN, 3 * MIN - 1, None, None, 0)
    interval("X", 3 * MIN - 1, 3 * MIN + 1, "0", 0.0, 1)
    interval("Q", 0, CLOSE - OPEN, "0.000001", 1.0, 1814500)
    i = spark.createDataFrame(
        intervals,
        "trading_date date,ticker string,quote_start_ns long,quote_end_ns long,is_eligible boolean,bid_ask_spread decimal(20,7),relative_spread_bps double,bid_size long,ask_size long",
    )
    minutes = M.intraday(t, q, i)
    print(minutes.schema.simpleString())
    assert dict(minutes.dtypes)["rolling_volume"] == "decimal(30,6)"
    assert dict(minutes.dtypes)["valid_quote_duration_ns"] == "bigint"
    assert dict(minutes.dtypes)["vwap"] == "decimal(24,8)"
    rows = minutes.withColumn("ns", F.expr("unix_micros(minute_start)*1000")).collect()
    by = {(r.ticker, (r.ns - OPEN) // MIN): r for r in rows}
    names = set("XTQRNVH")
    assert len(rows) == len(by) == 390 * len(names)
    assert all(by[x, m].ns == OPEN + m * MIN for x in names for m in range(390))
    for r in rows:
        assert r.trading_date == DAY_KEY and r.session_duration_ns == MIN
        assert 0 <= r.valid_quote_coverage_pct <= 100
        assert (r.trade_count == 0) == (r.vwap is None)
        assert (r.valid_quote_duration_ns == 0) == (r.avg_spread is None)
    first = by["X", 0]
    assert first.avg_spread == D("0.03333333") and first.valid_quote_coverage_pct == 50
    assert first.avg_bid_size == 30 and first.avg_ask_size == 60
    assert isclose(first.avg_relative_spread_bps, 14 / 3)
    assert by["X", 1].valid_quote_duration_ns == MIN and by["X", 1].avg_spread == D(
        ".04"
    )
    assert by["X", 2].valid_quote_duration_ns == by["X", 3].valid_quote_duration_ns == 1
    assert by["X", 2].avg_spread == 0 and by["X", 4].avg_spread is None
    assert by["T", 389].dollar_volume == D(".0000000002")
    assert (
        by["Q", 389].trade_count == 0 and by["Q", 389].valid_quote_coverage_pct == 100
    )
    assert (
        by["N", 0].trading_volume
        == by["N", 0].dollar_volume
        == by["N", 0].valid_quote_duration_ns
        == 0
    )
    assert all(by["V", j].rolling_volume is None for j in range(4))
    assert by["V", 4].rolling_volume == 350 and by["V", 5].rolling_volume == 550
    assert by["N", 4].rolling_volume == 0
    assert [j for j in range(390) if by["R", j].rolling_volatility is not None] == [
        15,
        32,
    ]
    assert isclose(
        by["R", 15].rolling_volatility,
        stdev(log((101 + j) / (100 + j)) for j in range(15)),
        abs_tol=1e-12,
    )
    # Recreate the tiny serving input to mirror the materialization boundary.
    frame = spark.createDataFrame([tuple(r)[:-1] for r in rows], minutes.schema)
    daily = M.daily(frame)
    print(daily.schema.simpleString())
    out = daily.collect()
    day = {r.ticker: r for r in out}
    assert len(out) == len(day) == len(names)
    for x, r in day.items():
        assert r.volume_change_pct is None and r.relative_spread_change_bps is None
        assert r.session_duration_ns == CLOSE - OPEN
        for field in M.COMPONENTS:
            assert isclose(
                sum(by[x, j][field] for j in range(390)), r[field], rel_tol=1e-12
            )
    assert day["X"].vwap == 109 and day["X"].trade_count == 2
    assert day["X"].valid_quote_duration_ns == 90 * S + 2 and day["X"].avg_spread == D(
        ".03777778"
    )
    assert isclose(day["X"].avg_relative_spread_bps, 500 * S / (90 * S + 2))
    assert day["Q"].ask_size_duration_sum == 3629000 * (CLOSE - OPEN)
    assert day["T"].vwap == D(".0002") and day["T"].avg_bid_size is None
    assert day["N"].vwap is None and day["N"].valid_quote_coverage_pct == 0
    assert day["Q"].avg_ask_size == 3629000 and day["Q"].valid_quote_coverage_pct == 100
    assert day["H"].vwap == D("1.00000001")
    print("Market fixtures passed", len(rows), len(out))
    return spark.createDataFrame(out, daily.schema)


def test_comparisons(spark, market):
    data = [
        (
            DAY_KEY,
            "X",
            True,
            D(i + 1),
            label,
            band,
            D(i),
            float(i * 2),
            D(i) / 10,
            float(i * 3),
        )
        for i, (label, band) in enumerate(zip(M.CLASSES, M.BANDS))
    ]
    data.append(
        (DAY_KEY, "X", True, D(".25"), "at_bid", M.BANDS[0], D(0), 0.0, D(0), 0.0)
    )
    for symbol in ["X", "T"]:
        data.append(
            (DAY_KEY, symbol, False, D(500), None, None, None, None, None, None)
        )
    events = spark.createDataFrame(
        data,
        "trading_date date,ticker string,is_matched boolean,trade_size decimal(18,6),price_classification string,spread_range string,prevailing_spread decimal(20,7),relative_spread_bps double,absolute_midpoint_deviation decimal(20,7),absolute_midpoint_deviation_bps double",
    )
    tq = M.comparisons(events, market)
    print(tq.schema.simpleString())
    rows = tq.collect()
    out = {r.ticker: r for r in rows}
    assert len(rows) == len(out) == 7
    x = out["X"]
    assert (x.eligible_trade_count, x.matched_trade_count, x.unmatched_trade_count) == (
        7,
        6,
        1,
    )
    assert isclose(x.match_rate_pct, 600 / 7) and isclose(x.unmatched_rate_pct, 100 / 7)
    assert x.avg_prevailing_spread == D(
        "1.66666667"
    ) and x.avg_absolute_midpoint_deviation == D(".16666667")
    assert (
        isclose(x.avg_relative_spread_bps, 20 / 6)
        and x.avg_absolute_midpoint_deviation_bps == 5
    )
    assert sum(x[k + "_count"] for k in M.CLASSES) == 6 and isclose(
        sum(x[k + "_pct"] for k in M.CLASSES), 100
    )
    assert out["T"].match_rate_pct == 0 and out["T"].unmatched_rate_pct == 100
    assert out["Q"].match_rate_pct is None and out["Q"].eligible_trade_count == 0
    for r in [out["T"], out["Q"]]:
        assert (
            r.at_bid_pct is None
            and r.at_bid_count == 0
            and r.avg_prevailing_spread is None
            and r.matched_volume == 0
        )
    buckets = M.spread_ranges(events)
    print(buckets.schema.simpleString())
    b = sorted(buckets.collect(), key=lambda r: r.spread_range_sort)
    assert [r.spread_range for r in b] == list(M.BANDS) and all(
        r.ticker == "X" for r in b
    )
    assert sum(r.trade_count for r in b) == 6 and sum(
        r.trading_volume for r in b
    ) == x.matched_volume == D("15.25")
    assert b[0].avg_trade_size == D(".625")
    print("Comparison fixtures passed", len(rows), len(b))


if __name__ == "__main__":
    session = (
        DatabricksSession.builder.serverless()
        .profile("tick-data-lakehouse")
        .getOrCreate()
    )
    try:
        test_precision(session)
        test_comparisons(session, test_market(session))
    finally:
        session.stop()
