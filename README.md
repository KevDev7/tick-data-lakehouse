# Tick Data Lakehouse

**V1 is complete.** The serverless Lakeflow Spark Declarative Pipelines (SDP) implementation passed acceptance for November 30 through December 3, 2026. The unpublished three-page dashboard helps analysts review prior-session U.S. stock activity, liquidity and trade prices relative to quotes.

[V1 summary](docs/v1_summary.md) · [December 3 execution report](docs/phase_9c_december_3_results.md) · [Project specifications](docs/project_specifications.md) · [Study notes](docs/notes/00_project_overview.md)

## Repository layout

- [sdp/](sdp/) contains the V1 pipeline. In the Databricks Git folder, use `sdp/bronze` as the pipeline root and the absolute path to `sdp` for `tick.python_root`. Register only [Bronze ingestion](sdp/bronze/ingest.py), [Silver definitions](sdp/silver/definitions.py) and [Gold definitions](sdp/gold/definitions.py).
- [pyspark/](pyspark/) holds the classic notebooks for V2–V4. [Shared configuration](pyspark/00_configuration.ipynb) imports the existing source manifest and market rules from `sdp/`. Keep this directory notebook-only to avoid shadowing the installed PySpark package.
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

| Version | Approach | Purpose |
| --- | --- | --- |
| 1 | Triggered serverless Spark Declarative Pipelines | Validate transformations and data quality |
| 2 | Classic PySpark notebooks | Establish a baseline with explicit worker counts |
| 3 | Manually tuned PySpark | Address bottlenecks observed in execution plans and Spark UI |
| 4 | Databricks-assisted tuning | Measure managed features individually and alongside manual changes |

Measure ingestion separately because gzip can limit parallel reads. Compare single-worker and multi-worker runs on daily loads and backfills. Record elapsed time, task duration distribution, shuffle, spill, utilization, cost per run, deadline compliance and dashboard latency where available.
