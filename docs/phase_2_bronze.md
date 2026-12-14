# Phase 2 — November 30 Bronze runbook

**Code and small-fixture validation complete. Production execution pending.** The owner creates and runs this triggered serverless SDP pipeline manually. The first update reads the two November 30 gzip files (about 13.1 GB compressed) and writes Delta streaming tables. Creating a pipeline and running a validation are separate from authorizing the full ingestion.

## 1. Verify the source pair

From the repository root on your computer, with Python 3.12 and AWS CLI v2 authenticated for S3 HeadObject with checksums, run the following immediately before each manual update.

```sh
.venv-tick-connect/bin/python -B scripts/check_bronze_sources.py before --trading-date 2026-11-30
```

Save the output. Both objects must match. Copy just the generated UUID for the UI. If either check fails, stop and investigate. Never replace a manifest entry just to pass the check. Use a fresh UUID for each new manual attempt and the same UUID for both feeds of that attempt.

The [manifest](../sdp/bronze/source_manifest.py) retains the approved Phase 1 metadata and SHA-256 values. The hash input is a UTF-8 compact JSON array in order of path, UTC timestamp with +00:00 offset, integer byte length, unquoted ETag, checksum type and CRC32. The [checker](../scripts/check_bronze_sources.py) runs two metadata requests. It does not fetch CSV bodies. The manual checks cover S3 fields unavailable to the streaming reader. Run them even on unchanged replays.

## 2. Create and configure in Databricks

1. In the workspace with the synced Git folder, choose **New → ETL pipeline**. Name it `tick-data-lakehouse-v1-bronze`. Choose **Add existing source code**. Use the Git folder on `main`.
2. In **Settings**, set the pipeline root folder and source code below. If needed, use the root folder menu → **Configure new root folder**. Select the existing folder without moving or copying files. Remove any sample sources or automatic source globs from the pipeline configuration.
3. Set the remaining values below, save, then inspect the pipeline graph using **Dry run** if available. Do not choose a run or full refresh just to validate the graph. A dry run can use compute. Stop on errors, unexpected targets or missing imports.

| Setting | Value |
| --- | --- |
| Pipeline root folder | `/Workspace/Users/knguyen2y@gmail.com/tick-data-lakehouse/sdp/bronze` |
| Only source file | `/Workspace/Users/knguyen2y@gmail.com/tick-data-lakehouse/sdp/bronze/ingest.py` |
| Publishing | Unity Catalog, default catalog `tick_data_lakehouse`, default schema `sdp_bronze` |
| Compute and mode | Serverless, Triggered, no schedule or continuous processing |
| Channel and edition | Current, Core if selectable |
| Run as | Your workspace identity with read access to both files and Git code, USE CATALOG, USE SCHEMA and CREATE TABLE in the target |
| Configuration under advanced settings | Key `tick.ingestion_run_id`, value the UUID from step 1, without quotes. Use Configuration, not SQL parameters. |
| Libraries, storage and checkpoints | No extra packages, custom storage path or manual checkpoint paths. Use managed defaults. |

The root makes `bronze_reader.py` and `source_manifest.py` importable. Leave them beside [ingest.py](../sdp/bronze/ingest.py). Neither tests nor scripts belong in the source list. The only targets should be `tick_data_lakehouse.sdp_bronze.trades` and `tick_data_lakehouse.sdp_bronze.quotes`. Keep flow names `trades_20261130` and `quotes_20261130` stable across updates.

## 3. Run and check

1. When ready for the full-day cost, confirm the source check is current, then choose **Run pipeline** with a normal incremental update of both tables. Do not select full refresh, reset checkpoints or enable a schedule.
2. Save the update ID alongside the manual run UUID. Record start/end times, flow durations, row counts, failures and reported compute usage when available. A failed update may leave one feed committed. Hold the pair for review before retrying.
3. Immediately after the attempt, including a partial failure, repeat the metadata check and save the output.

```sh
.venv-tick-connect/bin/python -B scripts/check_bronze_sources.py after --trading-date 2026-11-30
```

4. Block acceptance on any mismatch. Spark checks path, size and modification time against the manifest during ingestion. The pre/post checks additionally compare ETag and composite checksum. They cannot recover overwritten objects. Leave originals unchanged.
5. Inspect both targets in Catalog Explorer. Confirm 20 trade and 21 quote columns, source strings, November 30 only, complete lineage and the expected revision per feed. Investigate every rescued or corrupt row and any missing required header. Compare update metrics with the original 130,005,065 trades and 557,809,535 quotes. Follow [Phase 3](project_specifications.md#phase-3--bronze-acceptance) for complete reconciliation and a separately approved unchanged replay. Do not reread the gzip files just to count them.

## Fixture evidence and limits

On December 13, 2026, [the serverless test](../tests/bronze_fixtures.py) ran the shared Auto Loader reader on tiny gzip files in an isolated managed volume. It used a temporary Parquet sink and separate checkpoints. Spark stopped and the volume was removed.

| Test | Observed |
| --- | --- |
| Exact filename, same folder with another date | Only November 30 appeared |
| Duplicate trades, quoted lists, decimal text, leading zeros, nanoseconds | Preserved |
| Quoted and unquoted empty conditions, literal NULL | Both empties normalized to null, literal text retained |
| Short row, extra field, unclosed middle quote | All three retained with corruption evidence |
| Unclosed quote in final field | Accepted silently, as in Phase 1 |
| Reordered quote header and extra named field | Correct mapping and unexpected field rescued |
| Initial run → unchanged replay | 9 → 9 trade rows and 1 → 1 quote row, 20 and 21 columns respectively |

The test used synthetic lineage values. Both real object fingerprints were separately verified against S3 metadata. SDP registration was checked locally with simulated decorators. Actual SDP-managed checkpoints, Delta writes, full-day fidelity, timings and costs remain unverified. The optional test command `.venv-tick-connect/bin/python -B tests/bronze_fixtures.py` uses billable serverless compute and creates then removes a unique scratch volume in `tick_data_lakehouse.default`. No repeat is needed for setup.

See Databricks documentation for the [pipeline editor](https://docs.databricks.com/aws/en/ldp/multi-file-editor), [root imports](https://docs.databricks.com/aws/en/ldp/import-workspace-files), [Python configuration](https://docs.databricks.com/aws/en/ldp/parameters) and [append flows](https://docs.databricks.com/aws/en/ldp/developer/ldp-python-ref-append-flow).
