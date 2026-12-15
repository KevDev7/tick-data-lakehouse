# Pipeline performance comparison

**Decision pending.** V1 supplies accepted business results. V2 supplies the first classic PySpark development measurements. V3–V5 have no runs yet. No controlled speedup, cost reduction or SLA result has been established.

Start with the [V2 baseline report](v2_baseline_results.md) for the individual operations, input revisions, Delta versions and correctness totals. The [benchmark specification](project_specifications.md#phase-12--benchmark-and-optimize) defines the experiment. A dash below means unmeasured or inapplicable. Report a measured zero explicitly.

## What has been measured

### Classic notebooks · November 30, 2026

Elapsed seconds including the checks timed within each stage. The V2 column combines separate development executions. Keep it as a historical reference when controlled results become available.

| Work included | V2 baseline | V3 manual | V4 automatic | V5 combined |
| --- | ---: | ---: | ---: | ---: |
| Bronze initial load and validation | 3,971.73 | — | — | — |
| Silver staging | 525.48 | — | — | — |
| Silver intermediate | 462.50 | — | — | — |
| Gold market | 58.34 | — | — | — |
| Gold trade–quote | 17.58 | — | — | — |
| **Silver and Gold only** | **1,063.90** | — | — | — |
| **All measured operations** | **5,035.63** | — | — | — |
| Separate Bronze replay including validation | 21.87 | — | — | — |

**Choose the denominator before interpreting a result.** A run that starts from saved Bronze should be compared with Silver and Gold only. Counting the saved ingestion time as an optimization would imply a 78.87% improvement even if the downstream code ran at exactly the same speed.

The 3,941.64 seconds spent on the two initial Bronze streams alone exceed the 3,600-second target. Even eliminating all downstream work would leave this observed ingestion path over budget. Investigate the quote stream first for end-to-end delivery. For Spark transformation experiments, staging and intermediate together account for 987.98 of the 1,063.90 downstream seconds.

### V1 managed reference · separate measurement scope

The [V1 summary](v1_summary.md) covers four accepted sessions. The [November 30 build](phase_8_gold_results.md) used separate serverless SDP updates with overlapping flows inside some updates. Each update's elapsed time includes its own startup and planning. Interactive validation and dashboard delivery are outside those values. V2 timed individual notebook operations and included selected validation. Dividing these totals would confound execution strategy with timing boundaries.

| V1 November 30 update | Elapsed seconds |
| --- | ---: |
| [Bronze](phase_2_bronze_results.md) | 1,019.485 |
| [Silver staging](phase_5_staging_results.md) | 234.317 |
| [Quote intervals](phase_7_quote_interval_results.md) | 89.822 |
| [Trade matching](phase_7_trade_quote_results.md) | 227.393 |
| [Gold](phase_8_gold_results.md) | 86.575 |
| **Sum of five separate updates** | **1,657.592** |

The December 14 V1 billing reconciliation recorded 7.410562 DBUs (about $2.59 at effective list price) for these five initial updates. All nine V1 pipeline updates, including the replay and December 1–3, used 53.296869 DBUs (about $18.65 at effective list price). These figures exclude interactive work and separate AWS costs. They do not represent the invoice or a V2 cost estimate.

Retain V1's 33.93 GB quote staging spill, repeated trade scans and [range join expansion](phase_7_trade_quote_results.md) as leads for investigation. V1 recomputed its downstream views across accumulated dates. A single-date classic overwrite processes a different amount of work. Use the saved V1 evidence without new paid V1 experiments.

## Controlled comparison

Use the same business rules, Photon, two fixed workers, driver, runtime build, date and input snapshots for paired classic runs. Start with the [V2 configuration](v2_compute.json). Keep the justified one-second temporal join available throughout. Record any change to the strategy and the measured reason for it.

| Version | Intended change | Comparison |
| --- | --- | --- |
| V2 baseline | Fixed 200 shuffle partitions, AQE and automatic broadcast disabled | Establish comparable elapsed time, cost and output checks |
| V3 manual | Apply a measured manual change with automatic features still disabled | V3 vs V2 isolates manual changes |
| V4 automatic | Start from V2 and enable the agreed adaptive execution, skew handling, broadcast and automatic shuffle features | V4 vs V2 measures automatic effects. V4 vs V3 compares approaches |
| V5 combined | Apply the selected manual changes together with automatic features | V5 vs V4 isolates the added manual effect. V5 vs V3 isolates the added automatic effect |

### Results to fill after matched runs

Keep one copy of this table per workload and timing boundary. Use separate comparisons for initial ingestion, unchanged replay, a single stage, Silver through Gold from saved Bronze, full daily processing and backfills. Include a link to the supporting run records in each populated column.

| Controlled daily run | V2 | V3 | V4 | V5 |
| --- | ---: | ---: | ---: | ---: |
| Run IDs and evidence | — | — | — | — |
| Correctness accepted | — | — | — | — |
| Comparable successful runs | — | — | — | — |
| Median processing time (s) | — | — | — | — |
| Fastest–slowest (s) | — | — | — | — |
| Processing time reduction vs V2 (%) | — | — | — | — |
| Speedup vs V2 (×) | — | — | — | — |
| Net DBUs per successful run | — | — | — | — |
| Databricks attributable USD per success | — | — | — | — |
| Separate AWS attributable USD per success | — | — | — | — |
| Total attributable USD per success | — | — | — | — |
| Cost reduction vs V2 (%) | — | — | — | — |
| Runs meeting 60 minutes / eligible runs | — | — | — | — |
| Runs delivered by noon Eastern / eligible runs | — | — | — | — |

- **Time reduction (%)** = 100 × (reference seconds − candidate seconds) / reference seconds. A negative value means a regression.
- **Speedup (×)** = reference seconds / candidate seconds. Use the same statistic and run population for both versions.
- **Cost per success** = total attributable cost of all attempts, including failed attempts and retries, divided by successful runs. Combine Databricks and separately billed AWS costs once. Keep list-price estimates separate from invoiced charges.
- **Cost reduction (%)** = 100 × (reference cost per success − candidate cost per success) / reference cost per success. Leave ratios unavailable when a denominator is zero or evidence is missing.

### What to record for each run

| Evidence | Details |
| --- | --- |
| Identity and scope | Variant, commit, date, run ID, workload, first write or overwrite, warm or cold compute, concurrent activity |
| Inputs | Source fingerprints, upstream Delta table IDs and versions, layout changes, reused stages and checkpoint state |
| Configuration | Resolved runtime and access mode, driver and worker types and count, effective Photon and Spark settings, manual changes and hypothesis |
| Timing | UTC start and end, startup, reads and writes by stage, checks, retries, refresh, dashboard availability and query latency |
| Spark UI | Planned and executed join, input/output rows and bytes, shuffle read/write, spill to disk, task-time sum, median and maximum task duration, partition count, utilization |
| Correctness | Output versions before replacement, keys, populations, exact decimals, nanosecond boundaries, missing values, comparison outcomes, floating-point tolerances and discrepancies |
| Billing | Usage window, net DBUs, SKU, price basis, driver and worker infrastructure, idle allocation, failed attempts and separately billed storage or network |

### How to run a fair comparison

1. Choose a measured bottleneck and define the comparison scope. Keep the accepted input fixed. Never reset a shared Bronze checkpoint for a benchmark. Obtain approval before substantial compute, repeated full-day processing or worker-count experiments.
2. Preserve run evidence and output versions before the next variant replaces shared rows. Check the unexplained Silver version changes listed in the baseline report. Separate first builds from overwrites and record cache and cluster state.
3. Validate equivalent results before ranking performance. Use exact decimal and integer checks. For double-valued Gold controls, use the larger of 1e-10 absolute or 1e-9 relative tolerance. Investigate differences in matched rows, coverage or eligibility even if totals look similar.
4. Use wall-clock time for a complete run. Avoid adding overlapping work or treating aggregate task time as elapsed time. Report repeated comparable measurements and variability when approved. Keep individual observations labeled.
5. Evaluate the provisional processing target from validated source availability through verified dashboard availability. Track the noon Eastern business deadline separately. Select the lowest-cost correct configuration with reliable headroom, or record that the tested runs do not establish a qualifying configuration.
