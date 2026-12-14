"""Read-only preflight before a Silver-only update. Never starts a pipeline."""

from databricks.connect import DatabricksSession
from databricks.sdk import WorkspaceClient

PROFILE = "tick-data-lakehouse"
# See docs/phase_3_bronze_acceptance.md and docs/phase_4_silver_staging_profiling.md.
SNAPSHOTS = {
    "trades": ("dec6aa6a-c707-49db-bdf6-3ee5ec402d57", 2),
    "quotes": ("59a290ab-5399-4d07-a9f2-31307334d245", 2),
}


def check(w, spark):
    for feed, expected in SNAPSHOTS.items():
        table = "tick_data_lakehouse.sdp_bronze." + feed
        actual = (
            w.tables.get(table).table_id,
            spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").first().version,
        )
        if actual != expected:
            raise RuntimeError(
                f"{feed} changed. Recheck source revisions and event keys before staging."
            )
        print(feed, "matches Phase 4 snapshot", actual)


if __name__ == "__main__":
    session = DatabricksSession.builder.serverless().profile(PROFILE).getOrCreate()
    try:
        check(WorkspaceClient(profile=PROFILE), session)
    finally:
        session.stop()
