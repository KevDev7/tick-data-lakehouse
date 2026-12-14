"""Candidate-key audit and isolated collision handling for Silver staging."""

from pyspark.sql import Window, functions as F

SCOPE = ["trading_date", "source_file_version", "ticker"]
FAMILY = SCOPE + ["exchange", "trf_id", "id"]
EVENT = {"trades": FAMILY + ["sip_timestamp"], "quotes": SCOPE + ["sequence_number"]}
LINEAGE = {"source_file_path", "ingested_at", "ingestion_run_id"}


def collisions(rows, feed):
    """Run before admitting a changed snapshot. Inspect raw strings before casting."""
    return rows.groupBy(*EVENT[feed]).count().where("count > 1").drop("count")


def mark_events(rows, feed, repeated_keys):
    """An absent key list denotes an audited, collision-free snapshot (Phase 4).

    When the key audit finds collisions, compare original fields only for those
    events. Keep every report. Conflicting payloads require investigation.
    """

    def clean(frame):
        return frame.withColumns({"is_duplicate": F.lit(False), "_conflict": F.lit(False)})

    if repeated_keys is None:
        return clean(rows)
    keys = EVENT[feed]
    source, suspect = rows.alias("src"), repeated_keys.alias("suspect")
    on = [F.col("src." + k).eqNullSafe(F.col("suspect." + k)) for k in keys]
    matched = source.join(suspect, on, "left_semi")
    others = source.join(suspect, on, "left_anti")
    payload = [c for c in rows.columns if c not in LINEAGE and c not in keys]
    event = Window.partitionBy(*keys)
    copies = Window.partitionBy(*keys, *payload).orderBy("ingested_at", "ingestion_run_id")
    tagged = matched.withColumn("is_duplicate", F.row_number().over(copies) > 1)
    tagged = tagged.withColumn("_conflict", F.count_if(~F.col("is_duplicate")).over(event) > 1)
    return clean(others).unionByName(tagged)
