# Tick Data Lakehouse

**Status — Planning.** This repository currently contains project documentation and a local configuration template. No pipeline or infrastructure has been deployed.

The proposed dashboard will help investment analysts review the previous trading day's U.S. stock activity and liquidity. The engineering goal is to find the lowest-cost Spark configuration that reliably refreshes the dashboard by the morning deadline. The initial 60-minute processing target is provisional.

## Data flow

1. Download about one month of daily stock trades and quotes from [Massive Flat Files](https://massive.com/docs/flat-files/quickstart) as gzip-compressed CSVs. Copy them into a separate Amazon S3 source bucket for repeatable daily replays, retries and backfills.
2. Start each orchestrated run by ingesting the day's source files into **Bronze** Delta tables. Preserve raw events and source lineage.
3. In **Silver**, standardize timestamps, validate records and enrich events. Evaluate matching each trade with the latest eligible quote available at execution time.
4. In **Gold**, prepare daily and intraday metrics for a Databricks AI/BI dashboard. Candidates include share and dollar volume, trade count, VWAP, bid-ask spreads and trade prices relative to quote midpoints.

## Local credentials

If the local file is missing, run `cp -n .env.example .env`. In `.env`, enter the two **Flat Files S3** values from your [Massive dashboard](https://massive.com/dashboard).

| Variable | Massive field |
| --- | --- |
| `MASSIVE_S3_ACCESS_KEY_ID` | Access Key ID |
| `MASSIVE_S3_SECRET_ACCESS_KEY` | Secret Access Key |

The template includes Massive's endpoint and bucket. These settings identify the provider. Access to the project's own AWS bucket will be configured separately. No REST API key is needed for the planned downloads.

Keep credentials in the ignored local `.env` only. Leave `.env.example` blank for both keys. No download or credential validation runs automatically.

## Benchmark plan

Use identical trading dates and check output equivalence before comparing runs.

| Version | Approach | Purpose |
| --- | --- | --- |
| 1 | Triggered serverless Spark Declarative Pipelines | Validate transformations and data quality |
| 2 | Classic PySpark notebooks orchestrated by Lakeflow Jobs | Establish a baseline with explicit worker counts |
| 3 | Manually tuned PySpark | Address bottlenecks observed in execution plans and Spark UI |
| 4 | Databricks-assisted tuning | Measure managed features individually and alongside manual changes |

Measure ingestion separately because gzip can limit parallel reads. Compare single-worker and multi-worker runs on daily loads and backfills. Record elapsed time, task duration distribution, shuffle, spill, utilization, cost per run, deadline compliance and dashboard latency where available.

Final metrics, schemas, refresh deadline, cluster sizes and optimization settings remain open.
