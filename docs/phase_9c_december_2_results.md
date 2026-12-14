# Phase 9C · December 2 update and December 1 correction

[Databricks update](https://dbc-db4387fa-f176.cloud.databricks.com/pipelines/792fdda7-8282-48d6-a537-1d48f9e55392/updates/8159fedb-321a-46e4-a396-d6f1ba0c878a?o=7474648563362691) · [Phase 9B baseline](phase_9b_results.md) · [Specifications](project_specifications.md)

## Execution

One normal V1 serverless Photon update on commit `ec3fa85`, ID `8159fedb-321a-46e4-a396-d6f1ba0c878a`, ingestion UUID `02acb6d8-1934-4634-8683-62ebd5d91b64`. December 13, 2026 from 21:08:42.515 to 21:29:01.560 Central, **20 minutes 19.045 seconds** including startup. All 14 flows completed. All 107 pipeline events were informational. Pipeline returned to IDLE. No separate correction run, explicit full refresh, checkpoint reset, retry, extra sessions, tuning, replacement or orchestration. Timing excludes downstream validation and dashboard availability.

The Bronze IDs, version 3 snapshots and all four historical discovery entries matched Phase 9B before execution. The six S3 metadata checks agreed before and after. Only December 2 had new flows. [Manifest](../pipelines/bronze/source_manifest.py) SHA-256 metadata fingerprints follow.

| December 2 feed | Compressed bytes | Revision |
| --- | ---: | --- |
| Trades | 2,910,593,062 | `028746ae1998145c5de692a0da488a9b9f9b02b4c379a40612bbcc9b880c9f60` |
| Quotes | 8,357,973,148 | `3aa9757973f9051d760149b7ba28976613bae335c00a3e5542b743fc8d9d9256` |

## Performance

Query history for completed REFRESH statements in this update. Remote write bytes and disk spill are separate. Shuffle uses reported network bytes sent. Parallel work overlaps. Summed task time is not elapsed time or billable DBUs.

| Flow | Statement s | Read bytes | Remote write bytes | Shuffle bytes | Disk spill bytes | Task s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| trades_20261201 | 8.711 | 0 | 0 | 0 | 0 | 1.251 |
| trades_20261202 | 256.283 | 2,910,593,062 | 3,847,606,712 | 8,676,297,017 | 0 | 1,108.479 |
| trades_20261130 | 5.580 | 0 | 0 | 0 | 0 | 2.162 |
| quotes_20261202 | 770.913 | 8,357,973,148 | 11,865,998,845 | 48,271,302,938 | 0 | 4,258.494 |
| quotes_20261130 | 4.128 | 0 | 0 | 0 | 0 | 0.392 |
| quotes_20261201 | 3.165 | 0 | 0 | 0 | 0 | 0.222 |
| stg_trades | 323.069 | 45,292,672,224 | 16,742,313,697 | 124,730,467,889 | 0 | 8,812.556 |
| stg_quotes | 209.379 | 82,026,355,992 | 52,987,990,929 | 205,163,770,555 | 0 | 13,377.006 |
| int_quote_intervals | 56.831 | 28,603,543,810 | 26,296,514,406 | 70,475,177,705 | 1,672,018,930 | 3,109.108 |
| intraday_market_metrics | 41.591 | 1,943,012,516 | 678,085,009 | 6,550,852,326 | 0 | 629.256 |
| int_trades_with_quotes | 61.359 | 44,474,643,525 | 16,757,561,556 | 127,951,044,725 | 14,947,966,614 | 5,283.064 |
| daily_market_metrics | 7.646 | 494,118,193 | 4,181,735 | 11,094,351 | 0 | 7.863 |
| daily_trade_quote_metrics | 4.890 | 3,305,387,265 | 4,050,992 | 200,389,639 | 0 | 85.666 |
| daily_spread_range_metrics | 2.993 | 800,456,978 | 2,838,335 | 161,530,118 | 0 | 32.041 |
| **Total** | | 218,208,756,713 | 129,187,142,216 | 592,191,927,263 | 16,619,985,544 | 36,707.560 |

Bronze appended only the new pair. The four existing flows reported zero bytes read and written. All eight materialized views used COMPLETE_RECOMPUTE across all three dates. Their output counts included history. Planner diagnostics for alternative strategies follow.

| View | Changed query fingerprint | Other reported issue beyond input changes |
| --- | --- | --- |
| stg_trades | Yes | Incremental plan rejected by cost model |
| stg_quotes | Yes | — |
| int_quote_intervals | Yes | — |
| int_trades_with_quotes | No | Incremental plan rejected by cost model |
| intraday_market_metrics | Yes | Floating-point nondeterminism |
| daily_market_metrics | Yes | Floating-point nondeterminism |
| daily_trade_quote_metrics | No | Floating-point nondeterminism |
| daily_spread_range_metrics | No | Incremental plan rejected by cost model |

The largest network volumes came from quote staging, temporal matching and trade staging. Both staging views reported zero disk spill this time. Preserve these observations for later experiments. The changes in code, input size and execution conditions prevent attributing performance differences to one factor.

Exact revision selection stays in Bronze and the before/after manifest checks. Silver validates the expected path and fingerprint format without embedding a growing list of file literals. Session offsets and prior-date joins now work throughout the project's consecutive full trading days. This assumption does not extend to weekends, holidays, shortened sessions or clock changes. Future admissions within this week should require no downstream definition edits unless a business rule changes.

## Condition correction

[Trade policy 2026-12-13.2](../pipelines/silver/rules.py) and [fixtures](../tests/silver_fixtures.py) cover code 27 alone, with an odd-lot modifier and with restrictive or unresolved codes. Code 31 remains explicitly documented as unmapped. The synthetic checks also covered duplicate and conflict handling, 96 prior trade combinations, 40 quote combinations, three consecutive sessions and a missing intermediate ticker. Six append flow registrations and lineage checks passed before execution.

Two December 1 STNE rows at 10:05 and 13:03 Eastern gained activity eligibility. The first added 50,000 shares and $412,500, the second 46,540 shares and $383,955. Neither entered comparison metrics. Compared all 390 saved STNE minutes with the refreshed values. The two affected minutes changed count, volume, dollar volume and VWAP. Ten rolling volume and 32 volatility observations changed.

| STNE daily measure | Phase 9B | Corrected |
| --- | ---: | ---: |
| Trade count | 31,916 | 31,918 |
| Shares | 6,151,127.502874 | 6,247,667.502874 |
| USD | 50,546,883.791733324200 | 51,343,338.791733324200 |
| VWAP | 8.21749895 | 8.21800116 |
| Volume change | −13.903684% | −12.552430% |

December 1 now totals 122,727,770 activity trades, 15,433,207,513.667209 shares and 822,530,996,331.229871116743 USD. BACpK's code 31 row remains in staging with the unknown condition flag and neither eligibility flag. December 2 also contained one regular-session code 27 trade for POLE at 13:18 Eastern. Its 28,000 shares and $302,120 counted only toward activity.

## Validation

Both Bronze tables kept their IDs and advanced from version 3 to 4 once. Each has three discovery entries. Both earlier entries per feed remained intact. The appends added 22 trade and 94 quote Delta files and removed none. All six source paths and revisions reconciled. No corrupt or rescued rows, duplicate flags, event-key conflicts, unresolved corrections, invalid sessions or clock mismatches were found.

| Table | November 30 | December 1 | December 2 |
| --- | ---: | ---: | ---: |
| trades | 130,005,065 | 131,978,936 | 120,591,250 |
| quotes | 557,809,535 | 503,596,579 | 470,793,211 |
| stg_trades | 130,005,065 | 131,978,936 | 120,591,250 |
| stg_quotes | 557,809,535 | 503,596,579 | 470,793,211 |
| int_quote_intervals | 494,268,380 | 443,870,922 | 416,902,956 |
| int_trades_with_quotes | 112,823,561 | 114,110,510 | 104,323,961 |
| intraday_market_metrics | 5,171,790 | 5,172,570 | 5,176,860 |
| daily_market_metrics | 13,261 | 13,263 | 13,274 |
| daily_trade_quote_metrics | 13,261 | 13,263 | 13,274 |
| daily_spread_range_metrics | 38,163 | 37,944 | 37,338 |

- **History.** Compared Phase 9B per-ticker staging, interval, activity, comparison, change and grouped match controls. Only December 1 STNE activity and related fields changed. Comparisons used 1e-9 relative or 1e-10 absolute tolerance for doubles.
- **Temporal checks.** Interval signatures matched last quote states. No gaps, overlaps, invalid-state leakage or future matches. December 2 had 280,043 invalid intervals. All 104,323,961 eligible trade keys appeared exactly once with unchanged sequence, price and size. Of these, 104,188,938 matched and 135,023 were unmatched (126,602 invalid states, 3,808 ambiguous ties, 4,613 missing prior states).
- **Boundary check.** Seven December 2 ZNB rows initially disagreed with the floating-point validation query. The bid was 0.299700, ask 0.300300 and midpoint 0.3000000. The exact spread is 20 bp, while DOUBLE returned 19.999999999999996. The pipeline's decimal cross-products correctly selected [20, ∞). Verified all seven using exact decimals. Future validation should compare the decimal spread times 10,000 against the threshold times the midpoint.
- **Gold.** Schemas, unique keys, full ticker universes, 390 minutes per ticker, session resets, rolling values, weighted liquidity, exact volume and dollar sums, match populations, class shares and range totals reconciled. December 2 had 112,041,664 activity trades, 14,077,850,706.393580 shares and 722,212,986,031.292718539551 USD.
- **Prior session.** Independently checked both changes for all three dates with zero discrepancies. December 2 had 12,926 volume changes and 13,222 spread changes. Twenty tickers had no prior row and 328 had zero prior volume. STNE's December 2 volume of 4,498,676.745240 shares compared to corrected December 1 volume gives −27.994300%.
- **Dashboard.** Checked dashboard SQL for all three dates, including NVDA minutes, daily totals, comparison counts, classes and ranges. Updated the [unpublished draft](https://dbc-db4387fa-f176.cloud.databricks.com/sql/dashboardsv3/01f1f763327e17f1ab700417599ad05d?o=7474648563362691) in place and verified its definition by readback. The trading date defaults to December 2. The manual refresh label is December 13 at 22:29 Eastern. No browser retest this run. The SQL warehouse remained stopped.

## Billing and scope

The billing query for UTC usage date December 14, 2026 returned no posted rows for either the Phase 9B or December 2 update at validation time. Actual net DBUs and billed costs remain pending. Do not interpret missing billing rows as free usage. Statement totals above exclude interactive validation.

December 2 passed the checks above. Later admissions and replay or replacement tests have not started.
