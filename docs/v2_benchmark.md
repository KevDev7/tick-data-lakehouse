# V2 Silver and Gold benchmark

**November 30, 2026 data · December 15, 2026 execution · commit `1e6c3c0`**

All four notebooks passed on the first attempt. **20m 51.352s** elapsed between starting 02 and finishing 05, including handoffs. The operations timed inside the notebooks totaled **17m 42.46s**. Use the same boundary for future comparisons. This single run measures downstream overwrites from saved Bronze. Ingestion, dashboard delivery and end-to-end SLA attainment remain outside its scope.

## Run ledger

Times are UTC. Each link points to a one-time Databricks submission on the same existing cluster. Each notebook ran in order with the explicit trading date `2026-11-30`. The four submissions used separate notebook contexts in one Spark application. No retry, new persistent job, Bronze replay, other date or V3 change was involved.

| Notebook and run | Start | End | Run seconds | Timed checks (s) | Timed writes (s) | Timed sum (s) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| [02 staging](https://dbc-db4387fa-f176.cloud.databricks.com/?o=7474648563362691#job/762162850662264/run/688476490306864) | 06:46:50.106 | 06:57:02.884 | 612.778 | 98.30 | 460.91 | 559.21 |
| [03 intermediate](https://dbc-db4387fa-f176.cloud.databricks.com/?o=7474648563362691#job/97394344425738/run/1009413978882560) | 06:57:17.445 | 07:05:26.993 | 489.548 | 91.44 | 367.76 | 459.20 |
| [04 market](https://dbc-db4387fa-f176.cloud.databricks.com/?o=7474648563362691#job/991947434257686/run/535959337982726) | 07:05:42.926 | 07:06:52.127 | 69.201 | 2.86 | 31.61 | 34.47 |
| [05 comparisons](https://dbc-db4387fa-f176.cloud.databricks.com/?o=7474648563362691#job/709651853646255/run/318969050317992) | 07:06:59.715 | 07:07:41.458 | 41.743 | 1.26 | 8.32 | 9.58 |
| Total | | | 1,213.270 | 193.86 | 868.60 | 1,062.46 |

The 150.810s outside the timed sections within submissions include notebook setup, planning, metadata and untimed work. Handoffs added 38.082s. The [earlier development subtotal](v2_baseline_results.md) was 1,063.90s. The 1.44s difference cannot isolate AQE or establish a speedup. Code readability, input layouts, cache state and first builds versus overwrites differ.

## Configuration and evidence

- Cluster `1214-195617-uqw9z7yo`, Spark application `app-20261215064433-0000`, context `723581963493742843`. The cluster started cold with one on-demand m5d.xlarge driver, two fixed m5d.2xlarge workers, standard access, Photon and 10-minute auto-termination. Subsequent notebooks reused the warm cluster. Cache contents were uncontrolled. [Compute settings](v2_compute.json) apply with [volume logging](classic_measurement.md).
- Runtime selector `18.x-scala2.13`, Spark 4.1.0. Configuration run `654282907094393` took 38.306s. The session showed 200 initial shuffle partitions, skew handling, coalescing and stateless streaming AQE enabled, and 10 MiB static and 30 MiB adaptive broadcast thresholds. Both adaptive master flags and CBO were hidden from the notebook getter. A separate SQL SET returned CBO true. EXPLAIN on a synthetic range and the final measured plans confirmed Photon and AQE. The precise runtime patch was unavailable.
- All five workspace notebooks matched the Git sources. The ten table IDs were stable, with effective Predictive Optimization disabled, automatic clustering false and no clustering keys before and after. Existing files may retain prior layout. File inventory and prior maintenance history were not independently captured.
- Spark event logs supplied the [per-stage evidence](v2_benchmark_stages.csv). The reader needed explicit binary mode for the SDK gzip stream. Read rotated archives before the current file. The three delivered files contained 138 job starts and ends, 131 submitted and completed stages and 2,721 task starts and ends across the application, including work outside the benchmark. No application-end marker was observed. All measured stages fell inside exported command times, matched the committed cell text and reconciled exactly to expected successful tasks. The live UI also showed stage 30 with 58 tasks. No raw logs or notebook outputs are in Git.
- CSV notebook and cell numbers refer to the repository notebooks, counting Markdown cells from 1. Start and end use Unix milliseconds. Duration sums task wall time. Executor time and CPU nanoseconds are separate. The exported run view expands shared configuration, so its cell numbers differ.

## Correctness and Delta snapshots

Bronze trades and quotes both read version 2. Both source audits reported zero issues and zero repeated candidate keys. Trade audit took 29.64s and quote audit 51.31s. Staging validation took 5.74s and 11.61s. Intermediate checks took 12.04s for inputs, 59.93s for coverage and 19.47s for comparison validation.

| Table | Output Delta version | Rows | Write seconds |
| --- | ---: | ---: | ---: |
| stg_trades | 3 | 130,005,065 | 184.12 |
| stg_quotes | 5 | 557,809,535 | 276.79 |
| int_quote_intervals | 3 | 494,268,380 | 144.51 |
| int_trades_with_quotes | 3 | 112,823,561 | 223.25 |
| intraday_market_metrics | 3 | 5,171,790 | 27.81 |
| daily_market_metrics | 2 | 13,261 | 3.80 |
| daily_trade_quote_metrics | 2 | 13,261 | 5.10 |
| daily_spread_range_metrics | 2 | 38,163 | 3.22 |

- [Staging](phase_5_staging_results.md) preserved both feed populations. Volume eligibility was 121,524,427 trades, comparisons 112,823,561 and eligible quotes 504,904,757.
- [Intervals](phase_7_quote_interval_results.md) retained 295,446 invalid states. Valid, invalid and uncovered times totaled 305,708,538,409,552,528, 4,323,239,962,412,200 and 275,621,628,035,272 ns respectively. Five tickers had no regular quotes.
- [Matching](phase_7_trade_quote_results.md) reconciled 112,641,565 matches and 181,996 unmatched trades. Invalid states accounted for 172,185, no preceding state for 5,543 and ambiguous ordering for 4,268. Matched ages ranged from 1 to 23,393,366,373,985 ns.
- [Market metrics](phase_8_gold_results.md) reconciled 15,551,964,899.435016 shares and USD 815,654,724,835.553783959927. Across 13,261 tickers and 390 minutes, 2,585,942 minutes were empty and 1,469,434 volatility values were defined. There were 319 inactive tickers, 29 uncovered and zero non-null day-over-day changes.
- Matched volume was 14,865,173,263.500440 shares. At bid, at ask, inside, outside and locked counts were 20,616,399, 19,849,993, 65,723,752, 4,140,101 and 2,311,320. There were 335 tickers without candidates and 371 without matches.

These controls agree with the recorded V1 results. Validation used the existing notebook checks and saved reference totals. No exhaustive cross-version row comparison or additional source scan was performed.

## Spark measurements

Decimal GB, rounded. Remote shuffle is part of shuffle read. Task seconds sum parallel work. Memory spill counters were zero throughout. Spark task bytes can differ from Delta file sizes, especially with caching.

| Notebook | Jobs | Stages | Tasks | Input GB | Output GB | Shuffle read GB | Remote GB | Shuffle write GB | Disk spill GB | Task s | Executor CPU s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 02 | 32 | 30 | 904 | 19.512 | 13.631 | 19.963 | 9.979 | 19.963 | 7.430 | 7,792.730 | 6,686.079 |
| 03 | 31 | 29 | 1,227 | 17.418 | 14.405 | 51.651 | 25.255 | 51.651 | 0.456 | 6,907.627 | 5,916.182 |
| 04 | 34 | 34 | 382 | 0.238 | 0.241 | 1.628 | 0.803 | 1.561 | 0 | 338.904 | 297.357 |
| 05 | 33 | 31 | 197 | 0.046 | 0.002 | 0.035 | 0.018 | 0.035 | 0 | 58.106 | 40.017 |
| Total | 130 | 124 | 2,710 | 37.214 | 28.280 | 73.277 | 36.055 | 73.210 | 7.886 | 15,097.367 | 12,939.635 |

### What to investigate before V3

1. **Quote staging** took 276.79s. Stage 30 alone lasted 274.206s across 58 tasks. Min, median and max were 33.275s, 52.713s and 105.692s. It recorded no shuffle or spill. Inspect the slow tasks and input distribution before choosing a technique. The longest task took twice the median, which alone does not prove key skew.
2. **Trade staging and audits** account for almost all spill. Stage 17 spilled 6.339 GB in the trade write. Stage 10 spilled 1.091 GB during the quote audit. The trade write used a sort-merge join. Stage 23 read 11.946 GB of shuffle over 200 tasks. Look at the upstream sort and grouping costs separately from the quote write.
3. **Temporal matching** took 223.25s. Final adaptive execution 53 used a Photon shuffled hash left outer join by bin, ticker and date. Stage 68 wrote 26.810 GB of shuffle. Stage 73 read 31.300 GB across 200 tasks in 159.074s. Median task time was 12.442s and maximum 14.469s. Both stages recorded zero disk spill. The interval write and coverage check spilled 0.192 and 0.264 GB in stages 57 and 65.
4. **Bin expansion** was bounded. PhotonGenerate emitted 804,304,238 rows from 494,268,380 intervals versus 804,290,982 logical half-open memberships. The physical generator bins the end timestamp directly, while the logical count subtracts one nanosecond. The extra 13,256 rows match the number of tickers with regular quotes ending at the session boundary. The exact BIGINT predicate still enforced start-inclusive, end-exclusive matching. The join and writer each emitted 112,823,561 rows.

## Compute and cost

Cluster events show STARTING at 06:38:32.826 UTC, RUNNING at 06:45:15.485 and TERMINATING at 07:08:31.127. Startup took 402.659s. Running to termination request took 1,395.642s. Termination was verified. This 29m 58.301s lifecycle through the request includes preflight and post-run metadata queries. It is not a billing quantity.

The node timeline was incomplete. Through 06:50 UTC the driver averaged 39.0% CPU and 70.8% memory over seven node-minutes, workers 40.0% CPU and 30.0% memory over sixteen node-minutes. These averages include startup and omit most of the benchmark. Do not use them to size the cluster.

No matching billing rows had arrived during the final check. DBUs and USD remain pending. Reconcile cluster usage for December 15, 2026, 06:00–08:00 UTC with effective SKU prices and include only this session. AWS Cost Explorer access was previously denied. No new SQL warehouse was started. Use verified charges for cost comparisons.
