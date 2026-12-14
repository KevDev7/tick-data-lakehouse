# Tick Data Lakehouse

**V1 is complete.** The serverless Lakeflow Spark Declarative Pipelines (SDP) implementation passed acceptance for November 30 through December 3, 2026. The unpublished three-page dashboard helps analysts review prior-session U.S. stock activity, liquidity and trade prices relative to quotes.

[V1 summary](docs/v1_summary.md) · [December 3 execution report](docs/phase_9c_december_3_results.md) · [Project specifications](docs/project_specifications.md) · [Study notes](docs/notes/00_project_overview.md)

## Repository layout

- [sdp/](sdp/) contains the V1 pipeline. In the Databricks Git folder, use `sdp/bronze` as the pipeline root and the absolute path to `sdp` for `tick.python_root`. Register only [Bronze ingestion](sdp/bronze/ingest.py), [Silver definitions](sdp/silver/definitions.py) and [Gold definitions](sdp/gold/definitions.py).
- [pyspark/](pyspark/) groups classic notebooks by version on the same branch. [V2 configuration](pyspark/v2_baseline/00_configuration.ipynb) imports the existing source manifest and market rules from `sdp/`. Keep this directory notebook-only to avoid shadowing the installed PySpark package.
- [notebooks/](notebooks/) holds the original exploration. [Documentation](docs/), [dashboards](dashboards/), [scripts](scripts/) and [tests](tests/) remain shared.

## Data flow

1. Amazon S3 holds five sessions of stock trades and quotes from [Massive Flat Files](https://massive.com/docs/flat-files/quickstart) as ten gzip-compressed CSVs. December 4 remains unprocessed.
2. Auto Loader appends the approved source pairs to two **Bronze** streaming tables with source lineage and parsing diagnostics.
3. Four **Silver** views validate events, build quote intervals and match eligible trades to prevailing quotes at SIP report time. Invalid updates interrupt coverage.
4. Four **Gold** views supply daily and minute metrics, spread ranges and trade–quote comparisons.

The last update appended only December 3 to Bronze and recomputed all eight downstream views across four sessions. It took 25 minutes 42 seconds. The provisional 60-minute end-to-end target and noon Eastern delivery deadline remain unproven. V1 closed without SDP orchestration. Source replacement testing is deferred.

## Local credentials

If the local file is missing, run `cp -n .env.example .env`. In `.env`, enter the two **Flat Files S3** values from your [Massive dashboard](https://massive.com/dashboard).

| Variable | Massive field |
| --- | --- |
| `MASSIVE_S3_ACCESS_KEY_ID` | Access Key ID |
| `MASSIVE_S3_SECRET_ACCESS_KEY` | Secret Access Key |

The template includes Massive's endpoint and bucket. These settings identify the provider. Project bucket access is separate. Flat Files access does not require a REST API key.

Keep credentials in the ignored local `.env` only. Leave `.env.example` blank for both keys. No download or credential validation runs automatically.

## Benchmark plan

Use the saved V1 results as the reference. In V2 the project owner will write traditional PySpark notebooks on classic Databricks compute with step-by-step guidance. Check output equivalence on common dates before comparing runs.

| Version | Configuration | Repository folder | Purpose |
| --- | --- | --- | --- |
| V1 | SDP + Serverless | `sdp/` | Preserve the managed reference |
| V2 | Traditional PySpark baseline | `pyspark/v2_baseline/` | Measure baseline performance and cost |
| V3 | Manual optimization | `pyspark/v3_manual/` | Address measured V2 bottlenecks |
| V4 | Automatic optimization | `pyspark/v4_automatic/` | Evaluate automatic features against V2 without V3 changes |
| V5 | Combined manual and automatic optimization | `pyspark/v5_combined/` | Measure interaction between V3 changes and V4 features |

Only V2 has a classic notebook folder today. When each phase begins, copy the relevant notebooks from V2 for V3 and V4, then from V3 for V5. Apply the same automatic settings in V4 and V5.

Measure ingestion separately because gzip can limit parallel reads. Use two fixed workers for full-scale comparisons. Keep daily loads and backfills separate. Record elapsed time, task duration distribution, shuffle, spill, utilization, cost per run, deadline compliance and dashboard latency where available.
