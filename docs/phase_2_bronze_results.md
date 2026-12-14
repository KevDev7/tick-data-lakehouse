# V1 Bronze ingestion · November 30, 2026

**Completed December 13, 2026.** One incremental update of [tick-data-lakehouse-v1-sdp](https://dbc-db4387fa-f176.cloud.databricks.com/pipelines/792fdda7-8282-48d6-a537-1d48f9e55392) on serverless SDP with Photon. No full refresh or replay. The pipeline returned to IDLE.

| Run identifier | Value |
| --- | --- |
| Git commit | `fa32e0dc0adf3f62647b7784b08ca232982be0ee` |
| Pipeline update | `436e2a4a-54a5-4d29-a418-edfa9121602c` |
| Ingestion run | `dba0b758-a424-45fb-a869-2d45fa673f4a` |
| Destination | `tick_data_lakehouse.sdp_bronze` |

## Pipeline events

All times below are Central Standard Time on December 13. The update took 1,019.485 seconds from creation to completion, including 34.167 seconds before RUNNING. The flows overlapped. Their durations run from each flow's RUNNING event through COMPLETED.

| Scope | Start | End | Elapsed | Output rows |
| --- | --- | --- | ---: | ---: |
| Update | 18:21:08.088 | 18:38:07.573 | 16m 59.485s | 687,814,600 |
| Trades | 18:21:44.588 | 18:26:32.686 | 4m 48.098s | 130,005,065 |
| Quotes | 18:21:45.525 | 18:38:07.461 | 16m 21.936s | 557,809,535 |

Each flow reported zero backlog files and bytes. Both output counts matched the [exploration baseline](nov30-exploration.md). Counts came from flow metrics. All 25 observed update events were informational. No errors, warnings or retries appeared. Quotes finished last and determined the elapsed time. This measures Bronze only.

## Source and output checks

Both S3 HeadObject checks matched the [approved manifest](../pipelines/bronze/source_manifest.py) before and after the update, including modification time, size, ETag, checksum type and CRC32.

| Feed | Compressed bytes | Metadata SHA-256 before and after |
| --- | ---: | --- |
| Trades | 3,133,056,714 | `dcff352453ba8fc5d33833830ad9acdb61d5d7caae19acbcdbd264b0353d8978` |
| Quotes | 9,966,801,438 | `c0062f98ac726ce87936b51658b4457d38aae9696ddf3f4f1fc3bef77d029171` |

Both streaming table schemas matched in order and type (20 and 21 columns). One row per table had the expected source path, fingerprint, date, run ID and a populated ingestion timestamp. Both diagnostic fields were null in those samples. Population-wide diagnostic counts, fidelity checks and unchanged replay remain untested. No Phase 3 or Silver work was performed.

## Compute consumption

No usage rows had posted for this update when checked immediately after completion. DBUs and charges are pending. The separate Spark Connect session used for the bounded checks was stopped. This query isolates the pipeline update on its UTC billing date for later review.

```sql
SELECT sku_name, usage_unit, sum(usage_quantity) AS total, min(usage_start_time) AS start_utc, max(usage_end_time) AS end_utc
FROM system.billing.usage
WHERE usage_date = DATE '2026-12-14'
AND workspace_id = '7474648563362691'
AND usage_metadata.dlt_update_id = '436e2a4a-54a5-4d29-a418-edfa9121602c'
GROUP BY sku_name, usage_unit
```
