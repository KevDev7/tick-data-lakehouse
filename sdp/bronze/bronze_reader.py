"""Shared Auto Loader reader for the SDP flows and isolated fixture tests."""
from datetime import datetime

from pyspark.sql import functions as F

COLUMNS = {
    "trades": (
        "ticker conditions correction exchange id participant_timestamp price "
        "sequence_number sip_timestamp size tape trf_id trf_timestamp"
    ).split(),
    "quotes": (
        "ticker ask_exchange ask_price ask_size bid_exchange bid_price bid_size "
        "conditions indicators participant_timestamp sequence_number sip_timestamp "
        "tape trf_timestamp"
    ).split(),
}


def read_feed(spark, feed, source, version, run_id):
    directory, filename = source["path"].rsplit("/", 1)
    schema = ", ".join(f"{col} STRING" for col in COLUMNS[feed] + ["_corrupt_record", "_rescued_data"])
    rows = (
        spark.readStream.format("cloudFiles")
        .schema(schema)
        .options(**{
            "cloudFiles.format": "csv",
            "cloudFiles.schemaEvolutionMode": "rescue",
            "cloudFiles.includeExistingFiles": "true",
            "cloudFiles.allowOverwrites": "false",
            "cloudFiles.cleanSource": "OFF",
            "pathGlobFilter": filename,
            "header": "true",
            "inferSchema": "false",
            "delimiter": ",",
            "quote": '"',
            "multiLine": "false",
            "mode": "PERMISSIVE",
            "columnNameOfCorruptRecord": "_corrupt_record",
            "rescuedDataColumn": "_rescued_data",
        })
        .load(directory)
    )
    # Fail on unexpected inputs, including a nested copy with the same filename.
    # Never filter away source rows. S3-only checksums are checked outside Spark.
    path = F.col("_metadata.file_path")
    matches = (
        (path == source["path"])
        & (F.col("_metadata.file_size") == source["bytes"])
        & (F.col("_metadata.file_modification_time") == F.lit(datetime.fromisoformat(source["modified_utc"])))
    )
    checked_version = F.when(matches, F.lit(version)).otherwise(
        F.raise_error(F.concat(F.lit("Unapproved source metadata: "), path))
    )
    return rows.select(
        *COLUMNS[feed],
        path.alias("source_file_path"),
        checked_version.alias("source_file_version"),
        F.to_date(F.substring("_metadata.file_name", 1, 10), "yyyy-MM-dd").alias("trading_date"),
        F.lit(run_id).alias("ingestion_run_id"),
        F.current_timestamp().alias("ingested_at"),
        "_rescued_data",
        "_corrupt_record",
    )
