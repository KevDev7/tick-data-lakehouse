# Tick Data Lakehouse overview

These are study notes for building a prior-session U.S. equities dashboard with PySpark and Databricks. The [project specifications](../project_specifications.md) govern implementation decisions. The [exploration report](../nov30-exploration.md) and [notebook](../../notebooks/explore_nov30.ipynb) document the source observations.

## Reading guide

| Note | Question |
| --- | --- |
| [01 · Business requirements](01_business_requirements.md) | What decisions should the three dashboard pages support? |
| [02 · Business rules and data quality](02_business_rules_and_data_quality.md) | Which rows count, and why might a trade be unmatched? |
| [03 · Processing SLA and data delivery](03_processing_sla_and_data_delivery.md) | When is a refresh complete, and how will we compare cost and speed? |
| [04 · Data modeling and table design](04_data_modeling_and_table_design.md) | What does one row represent in each dataset? |
| [05 · Physical table schemas](05_physical_table_schemas.md) | What fields and types carry the information between layers? |
| [06 · Transformation logic and metrics](06_transformation_logic_and_metrics.md) | How do events become minute and daily measures? |

## Architecture

```mermaid
flowchart TD
    T["S3 trades CSV.gz"] --> BT["Bronze trades"] --> ST["stg_trades"]
    Q["S3 quotes CSV.gz"] --> BQ["Bronze quotes"] --> SQ["stg_quotes"]
    SQ --> I["int_quote_intervals"]
    I --> M["intraday_market_metrics"]
    ST --> M
    ST --> J["int_trades_with_quotes"]
    I --> J
    M --> D["daily_market_metrics"]
    J --> A["daily_trade_quote_metrics"]
    J --> R["daily_spread_range_metrics"]
    D --> P1["Daily Market Overview"]
    M --> P2["Intraday Liquidity Analysis"]
    A --> P3["Trade-Quote Analysis"]
    R --> P3
```

The same quote intervals support two different questions. How long was each spread available? What spread prevailed when a trade was reported? The first calculation weights by duration. The second gives each matched trade one vote.

## Technology and scope

| Item | Agreed scope |
| --- | --- |
| Source | Massive U.S. stocks SIP flat files in Amazon S3, `us-east-1`. One trades file and one quotes file per session. |
| Stored dates | November 30 through December 4, 2026. Five sessions, ten compressed CSV files, approximately 65 GB compressed. |
| Initial development | Only November 30, approximately 13.1 GB compressed. Select the two exact objects below. Introduce the other dates in Phase 9. |
| Processing | Daily triggered batch delivery. Read compressed originals remotely on Databricks. Keep originals unchanged. No local dataset download, uncompressed staging copy or separate Parquet conversion pass. |
| Storage | Unity Catalog `tick_data_lakehouse`, read-only external location `tick_data_source`. Each implementation has its own Bronze, Silver and Gold schemas, six schemas total. |
| First implementation | Serverless Lakeflow Spark Declarative Pipelines (SDP). Trigger Auto Loader ingestion into Bronze Delta streaming tables. Evaluate materialized views for Silver and Gold and verify refresh behavior. |
| Second implementation | Traditional PySpark on classic compute, orchestrated with Lakeflow Jobs. Use equivalent inputs, business logic, schemas and outputs. |
| Baseline | Initially materialize all ten business datasets in each implementation for inspection, validation and fair comparison. Reference and operational data are additional. |

Initial source root and relative keys, with no wildcard expansion:

```text
s3://tick-data-lakehouse-source-645968351825-us-east-1/us_stocks_sip/
  trades_v1/2026/11/2026-11-30.csv.gz
  quotes_v1/2026/11/2026-11-30.csv.gz
```

## Four planned pipeline configurations

Build **two implementations** and benchmark **four configurations**. V2, V3 and V4 share the classic PySpark implementation and its three schemas. The learning objective is to measure what manual Spark tuning and Databricks-managed optimization each contribute and how they interact.

| Version | Configuration | Purpose |
| --- | --- | --- |
| V1 | SDP + serverless compute | Managed reference implementation |
| V2 | Classic PySpark | Performance and cost baseline for classic compute |
| V3 | Classic PySpark + manual optimization | Practice traditional Spark tuning against measured bottlenecks |
| V4 | Classic PySpark + Databricks-assisted optimization | Evaluate automatic optimizations alone and in combination with manual tuning |

All four configurations are in scope. Select specific techniques and feature toggles during Phase 12.

## Development roadmap

Work manually on November 30 through Phase 8. Use accepted Bronze data for later profiling to avoid repeated decompression. These are planned steps. See the [acceptance criteria](../project_specifications.md#7-development-and-acceptance) before moving between phases.

| Phase | What to establish |
| --- | --- |
| 1 · Pre-Bronze validation | Verify the two paths, CSV parsing, source revisions and date selection. |
| 2 · Bronze | Ingest the single date, preserve raw strings and start timing each feed. |
| 3 · Bronze acceptance | Reconcile 687,814,600 rows and retry unchanged files without duplicating data. |
| 4 · Profile for staging | Validate numeric precision, keys, corrections, codes and auction rules. |
| 5 · Silver staging | Standardize both feeds and explain each analytical exclusion. |
| 6 · Profile for matching | Investigate ties, quote age, session edges and interval join feasibility. |
| 7 · Silver intermediate | Build intervals and retain one row per comparison-eligible trade. |
| 8 · Gold | Validate minute gaps and windows, then reconcile all four Gold datasets. |
| 9 · Dashboard and incremental loads | Add December 1–4, compare replays and test revised inputs. |
| 10 · Orchestration | Automate dependencies, validation, recovery, audit and publication. |
| 11 · Classic implementation | Reproduce all ten datasets and verify equivalent business outputs. |
| 12 · Benchmarking | Compare V1–V4 for correctness, cost and time under controlled conditions. |

For the decisions still awaiting evidence, see [open decisions](../project_specifications.md#5-open-decisions) and [deferred enhancements](../project_specifications.md#6-deferred-enhancements).

---

[Business requirements →](01_business_requirements.md)
