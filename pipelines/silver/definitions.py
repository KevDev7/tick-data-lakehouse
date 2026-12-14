"""V1 Silver staging and intermediate materialized views."""

import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.getActiveSession()
# Preserve the existing pipeline root and Bronze imports. Use the same Git checkout.
root = spark.conf.get("tick.python_root")
if root not in sys.path:
    sys.path.append(root)

from bronze.source_manifest import DATE, SOURCES  # noqa: E402
from silver.quality import collisions  # noqa: E402
from silver.intermediate import quote_intervals, trades_with_quotes  # noqa: E402
from silver.staging import stage_quotes, stage_trades  # noqa: E402


def approved(feed):
    rows = spark.read.table("tick_data_lakehouse.sdp_bronze." + feed)
    matches = F.lit(False)
    for day, (objects, versions) in SOURCES.items():
        matches = matches | (
            (F.col("trading_date") == day)
            & (F.col("source_file_path") == objects[feed]["path"])
            & (F.col("source_file_version") == versions[feed])
        )
    return rows.withColumn(
        "source_file_version",
        F.when(matches, F.col("source_file_version")).otherwise(
            F.raise_error("Unaudited Bronze revision: " + feed)
        ),
    )


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.stg_trades")
def stg_trades():
    rows = approved("trades")
    # November 30 was independently audited. Check new keys before eligibility.
    repeated = collisions(rows.where(F.col("trading_date") != DATE), "trades")
    return stage_trades(rows, repeated_keys=repeated)


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.stg_quotes")
def stg_quotes():
    rows = approved("quotes")
    # November 30 was independently audited. Check new keys before eligibility.
    repeated = collisions(rows.where(F.col("trading_date") != DATE), "quotes")
    return stage_quotes(rows, repeated_keys=repeated)


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.int_quote_intervals")
def int_quote_intervals():
    return quote_intervals(
        spark.read.table("tick_data_lakehouse.sdp_silver.stg_quotes").where(
            "NOT is_duplicate"
        )
    )


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.int_trades_with_quotes")
def int_trades_with_quotes():
    return trades_with_quotes(
        spark.read.table("tick_data_lakehouse.sdp_silver.stg_trades"),
        spark.read.table("tick_data_lakehouse.sdp_silver.int_quote_intervals"),
    )
