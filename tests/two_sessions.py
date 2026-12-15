"""Synthetic consecutive session acceptance checks. No pipeline or table operations."""

from datetime import date
from math import isclose

from silver_fixtures import (
    frame,
    trade,
    quote,
    stage_trades,
    stage_quotes,
    collisions,
    R,
)
from silver.intermediate import quote_intervals
from gold.metrics import intraday, daily


def check(spark):
    new = dict(
        trading_date=date.fromisoformat(R.NEXT_DAY),
        source_file_version="second",
        sip_timestamp=str(R.OPEN + 86_400_000_000_000),
    )
    third = dict(
        trading_date=date(2026, 12, 2),
        source_file_version="third",
        sip_timestamp=str(R.OPEN + 2 * 86_400_000_000_000),
    )
    for feed, make, stage in (
        ("trades", trade, stage_trades),
        ("quotes", quote, stage_quotes),
    ):
        rows = frame(spark, feed, [make("X"), make("X", **new), make("X", **new)])
        keys = collisions(rows.where("trading_date = date'2026-12-01'"), feed)
        result = stage(rows, keys)
        data = result.collect()
        assert len(data) == 3 and sum(x.is_duplicate for x in data) == 1
        assert all(x.trading_session == "regular" for x in data)
        if feed == "quotes":
            iq = quote_intervals(result.where("not is_duplicate")).collect()
            assert len(iq) == 2 and all(
                x.quote_duration_ns == 23_400_000_000_000 for x in iq
            )
    t = stage_trades(
        frame(
            spark,
            "trades",
            [
                trade("X", size="2"),
                trade("X", size="3", conditions="27", **new),
                trade("X", size="6", **third),
                trade("gap"),
                trade("gap", **third),
                trade("Y", **new),
                trade("Z", **new),
            ],
        )
    )
    q = stage_quotes(
        frame(
            spark, "quotes", [quote("X"), quote("X", ask_price="11", **new), quote("Z")]
        )
    )
    market = daily(intraday(t, q, quote_intervals(q))).collect()
    assert len(market) == 8
    for row in market:
        if row.ticker == "X" and row.trading_date == new["trading_date"]:
            assert row.volume_change_pct == 50 and isclose(
                row.relative_spread_change_bps, 2000 - 10000 / 9.5
            )
        elif row.ticker == "X" and row.trading_date == third["trading_date"]:
            assert (
                row.volume_change_pct == 100 and row.relative_spread_change_bps is None
            )
        else:
            assert (
                row.volume_change_pct is None and row.relative_spread_change_bps is None
            )
    print("Consecutive session checks passed")


if __name__ == "__main__":
    from databricks.connect import DatabricksSession

    s = (
        DatabricksSession.builder.serverless()
        .profile("tick-data-lakehouse")
        .getOrCreate()
    )
    try:
        check(s)
    finally:
        s.stop()
