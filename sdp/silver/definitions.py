"""V1 Silver staging and intermediate materialized views."""

import sys

from pyspark import pipelines as dp
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.getActiveSession()
# Preserve the existing pipeline root and Bronze imports. Use the same Git checkout.
root = spark.conf.get("tick.python_root")
if root not in sys.path:
    sys.path.append(root)

from bronze.source_manifest import DATE, ROOT  # noqa: E402
from silver.quality import collisions  # noqa: E402
from silver.intermediate import quote_intervals, trades_with_quotes  # noqa: E402
from silver.staging import stage_quotes, stage_trades  # noqa: E402


SILVER = "tick_data_lakehouse.sdp_silver."


def staging_inputs(feed):
    rows = spark.read.table("tick_data_lakehouse.sdp_bronze." + feed)
    # Exact revision admission lives in Bronze and the pre/post manifest audit.
    # Keep the Silver plan independent of the growing list of file literals.
    path = F.concat(
        F.lit(f"{ROOT}/{feed}_v1/"),
        F.date_format("trading_date", "yyyy/MM/yyyy-MM-dd"),
        F.lit(".csv.gz"),
    )
    matches = (F.col("source_file_path") == path) & F.col("source_file_version").rlike(
        "^[0-9a-f]{64}$"
    )
    approved = rows.withColumn(
        "source_file_version",
        F.when(matches, F.col("source_file_version")).otherwise(
            F.raise_error("Invalid Bronze lineage: " + feed)
        ),
    )
    # November 30 passed the independent event-key audit before admission.
    repeated = collisions(approved.where(F.col("trading_date") != DATE), feed)
    return approved, repeated


@dp.materialized_view(name=SILVER + "stg_trades")
def stg_trades():
    rows, repeated = staging_inputs("trades")
    return stage_trades(rows, repeated)


@dp.materialized_view(name=SILVER + "stg_quotes")
def stg_quotes():
    rows, repeated = staging_inputs("quotes")
    return stage_quotes(rows, repeated)


@dp.materialized_view(name=SILVER + "int_quote_intervals")
def int_quote_intervals():
    quotes = spark.read.table(SILVER + "stg_quotes")
    return quote_intervals(quotes.where("NOT is_duplicate"))


@dp.materialized_view(name=SILVER + "int_trades_with_quotes")
def int_trades_with_quotes():
    trades = spark.read.table(SILVER + "stg_trades")
    intervals = spark.read.table(SILVER + "int_quote_intervals")
    return trades_with_quotes(trades, intervals)
