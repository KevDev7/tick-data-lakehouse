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
| V1 coverage | November 30 through December 3, 2026. Four sessions, eight objects. The first pair below was used for layer-by-layer development. |
| Processing | Daily triggered batch delivery. Read compressed originals remotely on Databricks. Keep originals unchanged. No local dataset download, uncompressed staging copy or separate Parquet conversion pass. |
| Storage | Unity Catalog `tick_data_lakehouse`, read-only external location `tick_data_source`. Each implementation has its own Bronze, Silver and Gold schemas, six schemas total. |
| First implementation | Serverless Lakeflow Spark Declarative Pipelines (SDP) with Photon. Auto Loader feeds two Bronze Delta streaming tables and eight downstream materialized views. V1 ended without orchestration. |
| Second implementation | Owner-authored PySpark notebooks on classic Databricks compute. Use equivalent inputs, business logic, schemas and outputs. Lakeflow Jobs is a later learning topic. |
| Baseline | Initially materialize all ten business datasets in each implementation for inspection, validation and fair comparison. Reference and operational data are additional. |

Initial source root and relative keys, with no wildcard expansion:

```text
s3://tick-data-lakehouse-source-645968351825-us-east-1/us_stocks_sip/
  trades_v1/2026/11/2026-11-30.csv.gz
  quotes_v1/2026/11/2026-11-30.csv.gz
```

## Pipeline configurations and optional experiments

Plan for up to five versions across two implementations. V1 remains the accepted reference. V2–V5 share the classic PySpark schemas and business definitions. Compare notebook folders side by side on `main` without switching Git branches.

| Version | Configuration | Repository folder | Purpose |
| --- | --- | --- | --- |
| V1 | SDP + Serverless | `sdp/` | Preserve the managed reference |
| V2 | Traditional PySpark baseline | `pyspark/v2_baseline/` | Measure baseline performance and cost |
| V3 | Manual optimization | `pyspark/v3_manual/` | Address measured V2 bottlenecks |
| V4 | Automatic optimization | `pyspark/v4_automatic/` | Test an additional managed feature if measurements justify it |
| V5 | Combined manual and automatic optimization | `pyspark/v5_combined/` | Test the same feature with V3 if the interaction matters |

Only V2 has a classic notebook folder today. Keep Photon, Catalyst, AQE, automatic broadcast selection and cost-based optimization across all classic versions. Start V3 from V2. Create V4 from V2 and V5 from V3 only for justified experiments. See the [benchmark controls](../performance_comparison.md#classic-baseline-controls).

## Development roadmap

[V1 closed after December 3](../v1_summary.md). Phases 1–9 describe the accepted work. The owner will develop the V2 notebooks with step-by-step guidance.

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
| 9 · Dashboard and incremental loads | Accepted through December 3. December 4 and replacement testing are deferred. |
| 10 · Orchestration | Skipped for SDP. No automated publication or recovery was tested. |
| 11 · Classic implementation | Reproduce all ten datasets and verify equivalent business outputs. |
| 12 · Benchmarking | Use recorded V1 evidence and measure classic configurations under comparable conditions. |

For the decisions still awaiting evidence, see [open decisions](../project_specifications.md#5-open-decisions) and [deferred enhancements](../project_specifications.md#6-deferred-enhancements).

---

[Business requirements →](01_business_requirements.md)
