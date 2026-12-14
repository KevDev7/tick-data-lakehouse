# Processing SLA and data delivery

[Overview](00_project_overview.md) · [Project specifications](../project_specifications.md)

## Delivery and service levels

Refresh once per trading day of new data. Massive normally makes the previous day's files available by approximately 11 a.m. Eastern the following day. Files may arrive earlier, arrive late or be replaced under the same name. Determine readiness from the actual pair for the intended date.

| Measure | Requirement |
| --- | --- |
| Processing SLA | **Provisional target of 60 minutes** from availability of both validated inputs through verified dashboard availability. Start when the later input is ready. Settle the exact provider versus project S3 boundary in [open decisions](../project_specifications.md#5-open-decisions). |
| Business deadline | Previous session visible by **12:00 p.m. Eastern** on each applicable stakeholder business day, assuming timely delivery. Report deadline attainment separately even when delivery was late. |
| Stakeholder review | **12:15 p.m. Eastern**. The meeting time does not extend the noon deadline. |
| Completion | Both feeds and every required output pass validation, the dashboard refresh completes, and the displayed trading date and refresh time are verified. |

Track provider availability, transfer completion for each feed, pipeline start, Bronze, Silver, Gold and validation completion, and dashboard readiness. Include compute startup, processing, validation and dashboard refresh in elapsed processing time. Report transfer time separately and include it in the SLA if the provider boundary is chosen. Identify upstream delay separately from processing delay. For example, 11:30 a.m. readiness and 12:15 p.m. publication meet the 60-minute target but miss noon.

Historical replays measure processing feasibility. The four V1 sessions do not establish live delivery reliability.

## Two clocks, three examples

| Both inputs ready (ET) | Verified dashboard (ET) | Elapsed | Within 60 min | By noon |
| --- | --- | ---: | --- | --- |
| 10:30 a.m. | 11:20 a.m. | 50 min | Yes | Yes |
| 10:00 a.m. | 11:15 a.m. | 75 min | No | Yes |
| 11:30 a.m. | 12:15 p.m. | 45 min | Yes | No |

These are illustrative times. No pipeline benchmarks have been established.

## Readiness and recovery

- [Massive can replace a file under the same name](https://massive.com/knowledge-base/article/what-time-are-massives-flat-files-ready-each-day). Compare revisions, reconcile the intended pair and keep one active version per feed for the date.
- Track execution times from the first development run. Add automated auditing and recovery during orchestration. When replacing a date, revisit the following trading day's comparisons as well.
- Reject incomplete refreshes. Verify the trading date and refresh time in the [dashboard cache](https://docs.databricks.com/aws/en/dashboards/caching) after publication.

## Four planned pipeline configurations

Build **two implementations** and benchmark **four configurations**. V2, V3 and V4 share the classic PySpark implementation and its three schemas. The learning objective is to measure what manual Spark tuning and Databricks-managed optimization each contribute and how they interact.

| Version | Configuration | Purpose |
| --- | --- | --- |
| V1 | SDP + serverless compute | Managed reference implementation |
| V2 | Classic PySpark | Performance and cost baseline for classic compute |
| V3 | Classic PySpark + manual optimization | Practice traditional Spark tuning against measured bottlenecks |
| V4 | Classic PySpark + Databricks-assisted optimization | Evaluate automatic optimizations alone and in combination with manual tuning |

All four configurations are in scope. Select specific techniques and feature toggles during Phase 12.

## Phase 12 — Benchmark and optimize

Use [saved V1 evidence](../v1_summary.md) and establish V2 before tuning. Compare equivalent workloads and separate daily runs from backfills. Start classic tests with one and two workers. Hold driver and worker types, runtime, Photon, Adaptive Query Execution (AQE), input dates and materialization constant for worker-count comparisons. Test further sizes only as warranted.

For optimization comparisons, keep worker count and input revisions fixed. Document V2 defaults, including optimizations already active. Record the version in `pipeline_variant` and the actual settings for each run.

| Comparison | Question |
| --- | --- |
| V3 vs V2 | What did manual tuning of the measured bottleneck change? |
| V4 with managed changes alone vs V2 and V3 | How does Databricks-assisted tuning perform against the baseline and manual tuning? |
| V4 with managed and manual changes together vs V3 and managed-only V4 | Do the approaches complement each other, overlap or introduce a regression? |

- Repeat comparable runs across dates. Measure startup, individual gzip reads and Bronze writes, Silver, Gold, validation, dashboard refresh and query latency, and end-to-end time. Evaluate concurrent feed ingestion where practical. A single ordinary gzip stream limits source-read parallelism.
- Inspect execution plans, Spark UI and refresh history for task duration, skew, shuffle, spill, utilization and full recomputation. Separate managed allocation from fixed-worker comparisons.
- Include driver, workers, Databricks usage, infrastructure, startup, retries and failed attempts in attributable cost per successful run. Avoid double counting costs included in managed pricing.
- Tune a measured bottleneck. Test changes such as materialization, partitioning or join strategy individually against a correct baseline. Recheck equivalent output after each change.

**Accept when** all four configurations produce equivalent business outputs and the results distinguish manual, managed-only and combined effects on runtime and cost. Identify the lowest-cost tested configuration that reliably meets the provisional SLA with adequate headroom, or explicitly document that none did. Report runtime variation, deadline attainment, cost, evidence for each optimization and limits of the four-day V1 sample. No worker count or performance outcome is predetermined.

## Example of a cost trade-off

With identical node prices and one driver, two workers running 48 minutes use 144 node-minutes. Four workers running 29 minutes use 145. Both meet the time target in this hypothetical example. The faster run has 19 more minutes of headroom at almost the same node cost. Compare actual billing and repeated runs before choosing.

---

[← Business rules and data quality](02_business_rules_and_data_quality.md) · [Data modeling and table design →](04_data_modeling_and_table_design.md)
