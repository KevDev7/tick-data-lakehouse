"""Bronze SDP entry point. Set the pipeline root to sdp/bronze."""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from bronze_reader import read_feed
from source_manifest import SOURCES, source_for

spark = SparkSession.getActiveSession()
run_id = spark.conf.get("tick.ingestion_run_id", "").strip()
if not run_id:
    raise ValueError("Set tick.ingestion_run_id in pipeline Configuration before each update.")


def register(feed, day):
    source = source_for(day, feed)
    # Names identify existing SDP checkpoints. Never rename an admitted flow.
    suffix = day.replace("-", "")

    @dp.append_flow(target=feed, name=f"{feed}_{suffix}")
    def ingest():
        return read_feed(spark, feed, source, source["version"], run_id)


for feed in ("trades", "quotes"):
    dp.create_streaming_table(name=feed)
    for day in SOURCES:
        register(feed, day)
