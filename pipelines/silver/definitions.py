"""V1 Silver staging and intermediate materialized views."""

import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.getActiveSession()
# Preserve the existing pipeline root and Bronze imports. Use the same Git checkout.
root = spark.conf.get("tick.python_root")
if root not in sys.path:
    sys.path.append(root)

from bronze.source_manifest import DATE, OBJECTS, VERSIONS  # noqa: E402
from silver.intermediate import quote_intervals, trades_with_quotes  # noqa: E402
from silver.staging import stage_quotes, stage_trades  # noqa: E402


def approved(feed):
    # Phase 4 found zero event-key collisions on the two approved revisions.
    # The release preflight also verifies the Bronze table IDs and Delta versions.
    rows = spark.read.table("tick_data_lakehouse.sdp_bronze." + feed)
    matches = (
        (F.col("trading_date") == F.lit(DATE).cast("date"))
        & (F.col("source_file_path") == OBJECTS[feed]["path"])
        & (F.col("source_file_version") == VERSIONS[feed])
    )
    return rows.withColumn(
        "source_file_version",
        F.when(matches, F.col("source_file_version")).otherwise(
            F.raise_error("Unaudited Bronze revision: " + feed)
        ),
    )


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.stg_trades")
def stg_trades():
    return stage_trades(approved("trades"), repeated_keys=None)


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.stg_quotes")
def stg_quotes():
    return stage_quotes(approved("quotes"), repeated_keys=None)


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.int_quote_intervals")
def int_quote_intervals():
    return quote_intervals(spark.read.table("tick_data_lakehouse.sdp_silver.stg_quotes"))


@dp.materialized_view(name="tick_data_lakehouse.sdp_silver.int_trades_with_quotes")
def int_trades_with_quotes():
    return trades_with_quotes(
        spark.read.table("tick_data_lakehouse.sdp_silver.stg_trades"),
        spark.read.table("tick_data_lakehouse.sdp_silver.int_quote_intervals"),
    )
