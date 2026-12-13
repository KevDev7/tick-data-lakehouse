"""The only SDP source file. Set the pipeline root to pipelines/bronze."""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from bronze_reader import read_feed
from source_manifest import DATE, OBJECTS, ROOT, VERSIONS, fingerprint

spark = SparkSession.getActiveSession()
run_id = spark.conf.get("tick.ingestion_run_id", "").strip()
if not run_id:
    raise ValueError("Set tick.ingestion_run_id in pipeline Configuration before each update.")


def register(feed):
    source = OBJECTS[feed]
    expected = f"{ROOT}/{feed}_v1/2026/11/{DATE}.csv.gz"
    if source["path"] != expected or fingerprint(source) != VERSIONS[feed]:
        raise ValueError(f"Check the approved manifest for {feed}")

    dp.create_streaming_table(name=feed)

    @dp.append_flow(target=feed, name=f"{feed}_20261130")
    def ingest():
        return read_feed(spark, feed, source, VERSIONS[feed], run_id)


register("trades")
register("quotes")
