# Measuring the November 30 classic run

**Scope.** Time Silver through Gold from existing Bronze, including the normal input and output checks. Use a single session, two fixed workers and the [baseline controls](performance_comparison.md#classic-baseline-controls). Keep the same monitoring across variants. Do not count the old Bronze load, start a replay, change checkpoints or include interactive pauses in the sum of notebook timers.

## Compare equivalent work

The original V2 run included detailed acceptance checks in the notebook timers. The simplified notebooks keep routine checks with the transformations. Measure [Silver acceptance](../tests/notebooks/silver_acceptance.ipynb) and [Gold acceptance](../tests/notebooks/gold_acceptance.ipynb) separately, before another variant overwrites the outputs. Record their time and cost. Use identical checks across variants. Compare transformation times separately and never attribute a shorter validation phase to Spark tuning. Preserve the original measurements as historical evidence.

Record the audit decision for each feed across V2–V5. The [original V2 run](v2_benchmark.md#correctness-and-delta-snapshots) spent 29.64 seconds on trades and 51.31 seconds on quotes. Reusing those clean audits changes validation work. Do not subtract 80.95 seconds from historical timings or claim that amount as a measured speedup. Compare like-for-like runs or report the audit timings separately.

## Before starting

- The December 15 metadata check confirmed both automatic clustering and effective Predictive Optimization were off for the ten PySpark tables. The previous layout can persist. Record fresh input versions and check for intervening maintenance.
- On the stopped cluster, verify **Advanced options → Logging** has a restricted Unity Catalog volume for [compute log delivery](https://docs.databricks.com/aws/en/compute/configure#compute-log-delivery). Use a dedicated managed volume named `/Volumes/tick_data_lakehouse/pyspark_bronze/compute_logs`. Keep it separate from checkpoints. Restrict read access because logs can include query text, paths and other sensitive information. Account for storage and review retention after the experiment.
- Record the workspace Git commit, runtime build, cluster ID, start time in UTC, worker count, Photon, user isolation and cache state. Keep unrelated activity off this cluster. Obtain approval for the measured run.

## During the run

1. Start with `00_configuration`. Review AQE, broadcast, CBO, skew, coalescing and 200 initial partitions. Check hidden values separately. Stop on an unexpected override.
2. Use the November 30 default. Run All once in each notebook, sequentially, from 02 through 05. Skip Bronze and the fixture notebook. Stop on failures. Preserve the failed attempt before considering a retry.
3. While 02 runs, check the log delivery path. Databricks normally delivers about every five minutes. If delivery is missing after 02, preserve Spark UI evidence and investigate before 03. Avoid idle paid waiting.
4. Keep notebook outputs until collected. Record the first start and last finish in UTC, notebook timers, Delta versions, counts, eligibility, reconciliations and any pauses. Before restarting compute, inspect **Spark UI → SQL / DataFrame** for the executed range join, final adaptive plan, operator rows and bin expansion. In **Stages**, preserve the longest stage's task distribution, shuffle and spill for comparison with the reader. Record CPU and memory from **Metrics**. The [Spark UI changes on restart](https://docs.databricks.com/aws/en/compute/clusters-manage#view-compute-information-in-the-spark-ui).
5. Terminate promptly when done. Avoid restarting solely to retrieve metrics.

## Collect after shutdown

The reviewer can use the [local reader](../scripts/spark_metrics.py) with the existing CLI profile. It lists event files through the Files API and processes one application directory at a time. It never opens market data or starts compute. Keep raw logs out of Git. Select the directory for the measured application, and verify application timestamps against the run. Use a fresh filename under ignored `data/` for each result.

```sh
.venv-tick-connect/bin/python -B scripts/spark_metrics.py
mkdir -p data
.venv-tick-connect/bin/python -B scripts/spark_metrics.py '<session from listing>' > data/v2-session.json
```

- Cross-check delivered parts, application boundaries, job IDs and the last completed stage against Spark UI. Recollect once delivery settles if incomplete. A missing end event, an unreconciled stage or a missing field needs investigation. A partial log cannot establish whole-run totals. The reader handles plain and gzip Spark JSON events. The [first measured run](v2_benchmark.md) reconciled all measured tasks across three delivered files. Check coverage again on each run.
- Use each stage attempt once. Several jobs may reference a shared stage. `duration_ms` sums observed task attempt durations, including retries. It can exceed elapsed time. `executor_ms` and CPU nanoseconds are separate. Shuffle reads include local and remote bytes. Use the remote field for network reads. Keep missing values unknown. Spark I/O counters and Delta file sizes measure different things.
- Plan markers help locate candidates. A plan can contain both initial and final operators. Confirm the actual join in Spark UI. Check notebook attribution using times if IDs are absent. Keep only reviewed summaries in [the comparison](performance_comparison.md).
- Reconcile cluster usage by ID and UTC window against `system.billing.usage` and applicable prices when available. Separate setup, idle and retries. Use `system.compute.node_timeline` for node utilization if needed. Obtain separate approval before starting paid SQL compute. Reconcile AWS charges separately when billing access permits.
