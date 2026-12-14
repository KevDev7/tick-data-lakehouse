"""The only SDP source file. Set the pipeline root to pipelines/bronze."""
from pyspark import pipelines as dp
from pyspark.sql import SparkSession

from bronze_reader import read_feed
from source_manifest import ROOT, SOURCES, fingerprint

spark = SparkSession.getActiveSession()
run_id = spark.conf.get("tick.ingestion_run_id", "").strip()
if not run_id:
    raise ValueError("Set tick.ingestion_run_id in pipeline Configuration before each update.")


def register(feed, day, objects, versions):
    source = objects[feed]
    expected = f"{ROOT}/{feed}_v1/{day[:4]}/{day[5:7]}/{day}.csv.gz"
    if source["path"] != expected or fingerprint(source) != versions[feed]:
        raise ValueError(f"Check the approved manifest for {feed}")

    suffix = day.replace("-", "")

    @dp.append_flow(target=feed, name=f"{feed}_{suffix}")
    def ingest():
        return read_feed(spark, feed, source, versions[feed], run_id)


for feed in ("trades", "quotes"):
    dp.create_streaming_table(name=feed)
    for day, (objects, versions) in SOURCES.items():
        register(feed, day, objects, versions)
