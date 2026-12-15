# V2 development results

**Historical measurements.** These runs used the original settings with AQE disabled. The [revised baseline](performance_comparison.md#classic-baseline-controls) has no measured run yet.

**November 30, 2026 trading session · classic PySpark · two workers · Photon**

All ten tables passed the notebook checks. The reported populations and financial totals agreed with the [V1 reference](v1_summary.md). **The recorded operations took 1h 23m 55.63s in aggregate.** The notebooks ran separately during development on December 14, 2026. There was no timed start-to-finish job or dashboard delivery test.

The largest operation was the quote ingestion at **52m 39.37s**, or 62.74% of measured time. Bronze alone exceeded the provisional 60-minute processing target. For a comparison that reuses existing Bronze, the relevant Silver and Gold subtotal is **17m 43.90s**. See [Performance comparison](performance_comparison.md) for the rules for using these numbers.

## Timing ledger

Seconds from the notebooks' elapsed-time counters. Each write includes the Spark work triggered by the write. Checks include timed input audits and output validation. A dash means no separate timer was included.

| Notebook | Input checks (s) | Writes (s) | Output checks (s) | Total (s) | Share |
| --- | ---: | ---: | ---: | ---: | ---: |
| [01 Bronze](../pyspark/v2_baseline/01_bronze.ipynb) | — | 3,941.64 | 30.09 | 3,971.73 | 78.87% |
| [02 Silver staging](../pyspark/v2_baseline/02_silver_staging.ipynb) | 71.50 | 436.35 | 17.63 | 525.48 | 10.44% |
| [03 Silver intermediate](../pyspark/v2_baseline/03_silver_intermediate.ipynb) | 21.70 | 360.55 | 80.25 | 462.50 | 9.18% |
| [04 Gold market](../pyspark/v2_baseline/04_gold_market_metrics.ipynb) | — | 53.79 | 4.55 | 58.34 | 1.16% |
| [05 Gold trade–quote](../pyspark/v2_baseline/05_gold_trade_quote_metrics.ipynb) | — | 14.49 | 3.09 | 17.58 | 0.35% |
| **All measured operations** | **93.20** | **4,806.82** | **135.61** | **5,035.63** | **100.00%** |

### Individual writes and row counts

The row counts below describe the selected trading date. The Delta versions are observations at the indicated points in this run history. The classic schemas are under `tick_data_lakehouse`.

| Schema | Table | Write (s) | Rows | Delta version observed |
| --- | --- | ---: | ---: | --- |
| pyspark_bronze | trades | 782.27 | 130,005,065 | 1 at staging and unchanged replay |
| pyspark_bronze | quotes | 3,159.37 | 557,809,535 | 1 at staging and unchanged replay |
| pyspark_silver | stg_trades | 181.11 | 130,005,065 | 0 at write and intermediate, 1 at Gold |
| pyspark_silver | stg_quotes | 255.24 | 557,809,535 | 0 at write and intermediate, 3 at Gold |
| pyspark_silver | int_quote_intervals | 141.49 | 494,268,380 | 0 at write and Gold |
| pyspark_silver | int_trades_with_quotes | 219.06 | 112,823,561 | 0 at write, 1 at Gold |
| pyspark_gold | intraday_market_metrics | 47.62 | 5,171,790 | 0 at validation |
| pyspark_gold | daily_market_metrics | 6.17 | 13,261 | 0 at validation |
| pyspark_gold | daily_trade_quote_metrics | 8.96 | 13,261 | 0 at validation |
| pyspark_gold | daily_spread_range_metrics | 5.53 | 38,163 | 0 at validation |

**Check timings.** Staging audited trade and quote keys in 24.35s and 47.15s, then validated the outputs in 6.36s and 11.27s. Intermediate checked inputs in 21.70s, coverage in 60.40s and comparisons in 19.85s. The coverage check includes a separate ordering window over committed intervals.

**Timing boundaries.** The total includes the initial Bronze writes and one successful validation on those stored rows. The original validation expected zero null quote indicators and failed. The corrected check passed with 53,585,760, matching V1. No second initial load was needed. The failed check, fixtures, replay, unmeasured metadata and setup work, notebook pauses, startup, idle time and dashboard delivery are outside the sum. Use billing records for actual spend, including failed work.

**Separate replay.** With unchanged November 30 inputs and checkpoints, trades took 10.23s, quotes 4.80s and validation 6.84s. Both tables stayed at Delta version 1 and gained zero rows. The stream progress field for input rows was unavailable. The evidence comes from the versions and reconciled table counts.

## Reproduction context

- [Original compute configuration](v2_compute_original.json) and cluster metadata agreed on `tick-data-pyspark-v2`, one on-demand `m5d.xlarge` driver, two fixed on-demand `m5d.2xlarge` workers, Photon, `18.x-scala2.13` and 10-minute auto-termination. The API reported `USER_ISOLATION` for the automatic access mode. The exact runtime build and effective session overrides were not captured.
- Configured baseline settings disabled the Databricks and Spark adaptive optimizers, adaptive skew handling, adaptive partition coalescing and stateless streaming AQE. The automatic broadcast threshold was −1 and shuffle partitions were fixed at 200. No deliberate caching, repartitioning or manual skew mitigation was introduced.
- The [source manifest](../sdp/bronze/source_manifest.py) identified two compressed CSV objects. Live metadata fingerprints agreed before and after ingestion. Auto Loader processed trades then quotes with AvailableNow and separate feed/date checkpoints. Silver and Gold used date-scoped Delta writes. These were first builds. Replacing an existing date can have different write costs.
- Evidence comes from saved notebook outputs, including the archived initial Bronze run and corrected validation. The initial run ID was `13d21461-7b66-46ce-8957-9a362a11ec35`. The replay ID was `7dd7840c-4af9-4f94-bb0e-f268ca3d9dfc`. Git stores source cells without their execution outputs.
- Source checkpoints in Git were `e2fe2b5` for initial Bronze, `464b953` for corrected validation, `906c2fb` for the reorganized Bronze code, `0e83ee1` for staging, `0754466` for intermediate and `5f4c2a1` for both Gold notebooks. The last revision contains all six notebooks.

| Feed | Compressed bytes | SHA-256 metadata fingerprint |
| --- | ---: | --- |
| Trades | 3,133,056,714 | `dcff352453ba8fc5d33833830ad9acdb61d5d7caae19acbcdbd264b0353d8978` |
| Quotes | 9,966,801,438 | `c0062f98ac726ce87936b51658b4457d38aae9696ddf3f4f1fc3bef77d029171` |

## Correctness evidence

| Reference | November 30 V2 observations |
| --- | --- |
| [Bronze](phase_3_bronze_acceptance.md) | 687,814,600 rows. Trades had 12,961 tickers and quotes 13,261. There were 300 quote-only tickers and no trade-only tickers. Null conditions affected 30,274,364 trades and 993 quotes. No lineage or parsing issues. |
| [Staging](phase_5_staging_results.md) | Both feeds preserved all rows with zero repeated candidate keys. Volume eligibility covered 121,524,427 trades. There were 112,823,561 comparison candidates and 504,904,757 eligible quotes. Of 16 corrected originals, 13 contributed volume. Neither side of the 1,469 cancellation pairs contributed volume. |
| [Intervals](phase_7_quote_interval_results.md) | 493,972,934 usable intervals and 295,446 invalid ones. Five symbols had no regular quote update. Valid, invalid and uncovered durations were 305,708,538,409,552,528, 4,323,239,962,412,200 and 275,621,628,035,272 ticker-nanoseconds. All 13,261 ticker sessions balanced. |
| [Matching](phase_7_trade_quote_results.md) | 112,641,565 matched. The other 181,996 comprised 172,185 invalid states, 5,543 uncovered reports and 4,268 ambiguous ties. Matched ages ranged from 1 to 23,393,366,373,985 ns. Per-ticker candidate counts and checksums reconciled. |
| [Market Gold](phase_8_gold_results.md) | 390 minutes per ticker, 2,585,942 empty minutes and 1,469,434 defined volatility values. Total volume was 15,551,964,899.435016 shares and dollar volume was 815,654,724,835.553783959927 USD. No day-over-day values. No eligible activity for 319 tickers and no valid quote time for 29. |
| [Trade–quote Gold](phase_8_gold_results.md) | Matched volume was 14,865,173,263.500440 shares. Counts by class were 20,616,399 at bid, 19,849,993 at ask, 65,723,752 inside, 4,140,101 outside and 2,311,320 at the locked price. There were 335 tickers with no candidates and 371 with no matches. Spread-band totals reconciled by ticker. |

These checks support agreement on the measured populations. V2 did not repeat V1's exhaustive trade-key comparison or independent sampled timeline reconstruction. Checksums can collide. Subsequent dates and non-null day-over-day changes remain untested in V2.

## Performance evidence and unresolved questions

1. **Ingestion dominates.** The streams ran sequentially. Each feed came from one gzip file. Inspect the read stage, active tasks, executor utilization and write stages before attributing the elapsed time to decompression, storage or any other cause.
2. **The temporal join was bounded in the plan.** The saved EXPLAIN showed a Photon shuffled hash left outer join on ticker, date and bin, 200 shuffle partitions, one-second bins of 1,000,000,000 ns and exact BIGINT start-inclusive, end-exclusive comparisons. Interval arithmetic projected 804,290,982 logical bin memberships, about 1.63× the interval count. Actual generated rows and spill require the executed Spark UI profile.
3. **Some Silver versions changed between consumers.** The table above records the observations. Inspect Delta history and layout before benchmarking. The causes and physical effects remain unknown. Preserve a common input snapshot for each stage comparison.
4. **Resource and billing evidence is incomplete.** V2 read/write bytes, shuffle, disk spill, task time, task skew, utilization, actual DBUs, Databricks charges and AWS charges were not present in the saved outputs. Treat these as unknown. Keep V1's serverless measurements separate.

## December 15 follow-up

- Unity Catalog reported inherited Predictive Optimization enabled on all ten classic tables. All ten reported `clusterByAuto=true`. Only `pyspark_silver.stg_quotes` listed a key (`sip_timestamp`). These are current metadata observations. They do not establish when files were rewritten or why a version advanced.
- Seven cluster event pairs from December 14–15 totaled 234.58 minutes between RUNNING and TERMINATING. This includes development and idle time and excludes startup. It cannot establish billable usage or per-stage task time. No cluster log delivery was configured. SQL query history did not provide the notebook stage metrics.
- AWS Cost Explorer denied the cluster-tagged cost request. Reconcile actual charges separately from list prices. Before attributing Silver changes, review Delta history for the three affected tables and correlate operation timestamps with predictive maintenance history. Keep the original notebook observations above intact.
