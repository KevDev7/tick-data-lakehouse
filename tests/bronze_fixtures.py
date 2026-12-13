"""Opt-in serverless integration test. Only writes to a fresh scratch volume."""
import gzip
import io
import sys
import uuid
from pathlib import Path

from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import VolumeType

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipelines/bronze"))
from bronze_reader import read_feed

PROFILE = "tick-data-lakehouse"
TRADE = 'A,"12,37",0,4,001,123,180.330000,4,1796029249767148748,0.882840,1,0,0'
TRADES = [
    "ticker,conditions,correction,exchange,id,participant_timestamp,price,"
    "sequence_number,sip_timestamp,size,tape,trf_id,trf_timestamp",
    TRADE, TRADE, TRADE.replace('"12,37"', ''), TRADE.replace('"12,37"', '""'),
    TRADE.replace('"12,37"', 'NULL'), TRADE + ",extra", TRADE.rsplit(",", 1)[0],
    TRADE[:-1] + '"0', TRADE.replace('"12,37"', '"12,37'),
]
QUOTES = [
    "ask_exchange,ticker,ask_price,ask_size,bid_exchange,bid_price,bid_size,"
    "conditions,indicators,participant_timestamp,sequence_number,sip_timestamp,"
    "tape,trf_timestamp,new_field",
    '4,XYZ,10.00,0,7,9.00,50,"1,2",,1,2,3,4,0,surprise',
]


def check(spark, files, root, feed, lines):
    folder = f"{root}/{feed}"
    files.create_directory(folder)
    data = gzip.compress(("\n".join(lines) + "\n").encode())
    for day in ("2026-11-30", "2026-11-29"):
        files.upload(f"{folder}/{day}.csv.gz", io.BytesIO(data))
    path = f"{folder}/2026-11-30.csv.gz"
    meta = spark.read.text(path).selectExpr(
        "_metadata.file_path AS path", "_metadata.file_size AS size",
        "unix_millis(_metadata.file_modification_time) AS ms"
    ).first()
    from datetime import datetime, timezone
    source = dict(path=meta.path, bytes=meta.size,
                  modified_utc=datetime.fromtimestamp(meta.ms / 1000, timezone.utc).isoformat())
    assert meta.path.endswith(path) and meta.size == len(data)
    out = f"{root}/out_{feed}"
    for attempt in ("first", "replay"):
        stream = read_feed(spark, feed, source, "fixture", attempt)
        query = (stream.writeStream.format("parquet")
                 .option("checkpointLocation", f"{root}/checkpoint_{feed}")
                 .trigger(availableNow=True).start(out))
        query.awaitTermination()
        rows = spark.read.parquet(out).collect()
        print(feed, attempt, len(rows), "rows", len(rows[0]), "columns")
        assert len(rows) == len(lines) - 1
        for row in rows:
            assert row.source_file_path == meta.path and row.source_file_version == "fixture"
            assert str(row.trading_date) == "2026-11-30" and row.ingestion_run_id == "first"
            assert row.ingested_at and len(row) == (20 if feed == "trades" else 21)
        if feed == "trades":
            print([(r.conditions, r._corrupt_record, r._rescued_data) for r in rows])
            valid = [r for r in rows if r.conditions == "12,37" and r.trf_timestamp == "0"]
            assert len(valid) >= 2
            assert any(r._corrupt_record for r in rows)
            assert sum(r.conditions is None for r in rows) >= 2
            assert any(r.conditions == "NULL" for r in rows)
            assert all(r.size == "0.882840" and r.price == "180.330000" and r.id == "001"
                       and r.sip_timestamp == "1796029249767148748" for r in valid)
        else:
            r = rows[0]
            print(r)
            assert r.ticker == "XYZ" and r.ask_exchange == "4" and r.indicators is None
            assert "surprise" in r._rescued_data and r._corrupt_record is None


def main():
    w = WorkspaceClient(profile=PROFILE)
    name = "bronze_test_" + uuid.uuid4().hex
    volume = w.volumes.create("tick_data_lakehouse", "default", name, VolumeType.MANAGED)
    print(volume.full_name)
    try:
        spark = DatabricksSession.builder.serverless().profile(PROFILE).getOrCreate()
        try:
            for feed, lines in (("trades", TRADES), ("quotes", QUOTES)):
                check(spark, w.files, f"/Volumes/tick_data_lakehouse/default/{name}", feed, lines)
        finally:
            spark.stop()
            print("Spark stopped")
    finally:
        w.volumes.delete(volume.full_name)
        print("Scratch volume removed")


if __name__ == "__main__":
    main()
