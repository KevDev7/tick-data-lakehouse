"""Four V1 serving views. Phase 8 is limited to the accepted November 30 inputs."""

import sys
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

spark = SparkSession.getActiveSession()
root = spark.conf.get("tick.python_root")
if root not in sys.path:
    sys.path.append(root)

from gold import metrics as M  # noqa: E402
from silver.rules import DAY  # noqa: E402

GOLD = "tick_data_lakehouse.sdp_gold."


def silver(name):
    return spark.read.table("tick_data_lakehouse.sdp_silver." + name).where(
        f"trading_date = date'{DAY}'"
    )


@dp.materialized_view(name=GOLD + "intraday_market_metrics")
def intraday_market_metrics():
    return M.intraday(
        silver("stg_trades"), silver("stg_quotes"), silver("int_quote_intervals")
    )


@dp.materialized_view(name=GOLD + "daily_market_metrics")
def daily_market_metrics():
    return M.daily(spark.read.table(GOLD + "intraday_market_metrics"))


@dp.materialized_view(name=GOLD + "daily_trade_quote_metrics")
def daily_trade_quote_metrics():
    return M.comparisons(
        silver("int_trades_with_quotes"),
        spark.read.table(GOLD + "daily_market_metrics"),
    )


@dp.materialized_view(name=GOLD + "daily_spread_range_metrics")
def daily_spread_range_metrics():
    return M.spread_ranges(silver("int_trades_with_quotes"))
