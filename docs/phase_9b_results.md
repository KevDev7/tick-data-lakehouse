# Phase 9B · December 1 incremental update

[Pipeline update](https://dbc-db4387fa-f176.cloud.databricks.com/pipelines/792fdda7-8282-48d6-a537-1d48f9e55392/updates/37038b79-f2bc-4264-841d-3067ec126b3e?o=7474648563362691) · [November controls](phase_8_gold_results.md) · [AI/BI draft](https://dbc-db4387fa-f176.cloud.databricks.com/sql/dashboardsv3/01f1f763327e17f1ab700417599ad05d?o=7474648563362691)

## Scope and preflight

One ordinary, unselected serverless Photon update on commit `814a6f8`. Update `37038b79-f2bc-4264-841d-3067ec126b3e` ran December 13 from 20:26:13.114 to 20:46:53.419 Central (1,240.305 seconds). All 12 flows completed. The pipeline returned to IDLE. No explicit full refresh, checkpoint reset, retry, new pipeline, tuning, dates beyond December 1, replacement or orchestration. This measures pipeline time only. It does not establish compliance with the full delivery SLA.

The original Bronze IDs and Delta versions (2), both discovery entries and upstream Silver metadata matched the accepted snapshot before execution. The configuration changed only the ingestion UUID to `58ca9744-b991-48b2-9729-f000819f65b4`. Existing flow names stayed intact. Each new flow admits one exact December 1 filename and verifies path, size and modification time. The four S3 metadata checks, including ETags and composite CRC32 checksums, agreed before and after. [Manifest](../pipelines/bronze/source_manifest.py) fingerprints for December 1 follow.

| Feed | Compressed bytes | SHA-256 of metadata |
| --- | ---: | --- |
| Trades | 3,184,405,949 | `2f8dfe9042ea27804fe248776f35cb3fc40fab2a24813c4c192d0b70ccb402de` |
| Quotes | 8,993,640,912 | `c383047416730ad70e220d8fe1eefbb0a3be7b158bb15416da344036e342d8a2` |

The [two-session fixture](../tests/two_sessions.py) passed before execution. The December event-key checks ran inside staging against the new Bronze rows, avoiding an extra gzip scan. Only repeated keys invoke original-field comparison. Trade families remain separate from individual reports. Duplicate quotes cannot supersede their originals.

## Execution evidence

Query history for the 12 completed REFRESH statements. Times in seconds. Shuffle uses network bytes sent. Remote writes and local spill are separate. Tasks and flows overlap. Totals exclude validation, dashboard use and billing queries.

| Flow | Statement s | Read bytes | Remote write bytes | Shuffle bytes | Disk spill bytes | Task s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| trades_20261201 | 290.982 | 3,184,405,949 | 4,215,943,002 | 7,678,357,021 | 0 | 1,304.799 |
| trades_20261130 | 6.058 | 0 | 0 | 0 | 0 | 0.882 |
| quotes_20261130 | 5.391 | 0 | 0 | 0 | 0 | 1.637 |
| quotes_20261201 | 895.862 | 8,993,640,912 | 12,872,676,984 | 45,983,801,425 | 24,154,652,998 | 4,707.277 |
| stg_trades | 178.871 | 19,451,321,997 | 11,466,780,216 | 48,942,823,514 | 1,189,433,665 | 3,794.925 |
| stg_quotes | 137.668 | 34,231,905,721 | 31,176,242,518 | 20,863,468,504 | 59,145,189,525 | 5,706.097 |
| int_quote_intervals | 42.341 | 16,990,177,347 | 18,249,098,514 | 42,486,365,758 | 949,532,678 | 2,021.847 |
| int_trades_with_quotes | 72.800 | 34,629,129,608 | 11,409,545,181 | 83,451,584,113 | 10,179,822,509 | 3,864.635 |
| intraday_market_metrics | 59.656 | 15,580,066,381 | 456,654,472 | 3,530,921,824 | 0 | 364.669 |
| daily_market_metrics | 4.765 | 366,448,489 | 2,730,951 | 4,327,651 | 0 | 5.645 |
| daily_spread_range_metrics | 6.354 | 549,473,533 | 2,003,082 | 80,171,226 | 0 | 40.252 |
| daily_trade_quote_metrics | 4.254 | 2,242,616,718 | 2,754,551 | 106,006,739 | 0 | 56.443 |
| **Total** | | 136,219,186,655 | 89,854,429,471 | 253,127,827,775 | 95,618,631,375 | 21,869.108 |

The November flows wrote nothing. Each Bronze table advanced once to version 3 via append, adding 24 trade files and 101 quote files with zero removals and unchanged table IDs. December 1 contributed 131,978,936 trades and 503,596,579 quotes.

SDP selected COMPLETE_RECOMPUTE for all four Silver and four Gold views. Each processed history as well as December 1. Every plan reported a changed query fingerprint. The trade staging planner also rejected an incremental option on cost. Some dependent plans reported input schema changes. Intraday, daily market and daily trade–quote plans flagged floating-point nondeterminism. This run changed code as well as data, so it cannot predict steady-state refresh behavior for unchanged code.

Keep the quote staging spill (59.15 GB), quote ingestion spill (24.15 GB), trade–quote shuffle (83.45 GB), and repeated trade staging reads for benchmarking. Query rows read can include repeated reads and metadata. Use Delta history and output reconciliations for row counts.

## Condition mapping review

No quote condition or indicator combinations were flagged as unknown. Three regular-session trades had only the unknown-condition exclusion. The current rules kept all three in Bronze and staging and excluded them from activity and comparison metrics.

| Ticker | Code | Rows | Shares | USD |
| --- | ---: | ---: | ---: | ---: |
| STNE | 27 | 2 | 96,540 | 796,455 |
| BACpK | 31 | 1 | 50,000 | 1,081,500 |

[Massive's public trade conditions](https://massive.com/glossary/conditions-indicators) mark 27 (Stopped Stock) as updating volume. I recommend adding it for activity only in a reviewed policy revision. For STNE that would add the shares and dollars above and affect VWAP, rolling observations and day-over-day volume. Code 31 is absent from the public trade table. Keep it excluded until confirmed from the trade-specific reference. Do not infer trade semantics from another namespace. No policy change or second update was made.

## Acceptance results

All ten tables reconciled under the current policy. The mapping question above remains for business review.

| Table | November 30 rows | December 1 rows |
| --- | ---: | ---: |
| trades | 130,005,065 | 131,978,936 |
| quotes | 557,809,535 | 503,596,579 |
| stg_trades | 130,005,065 | 131,978,936 |
| stg_quotes | 557,809,535 | 503,596,579 |
| int_quote_intervals | 494,268,380 | 443,870,922 |
| int_trades_with_quotes | 112,823,561 | 114,110,510 |
| intraday_market_metrics | 5,171,790 | 5,172,570 |
| daily_market_metrics | 13,261 | 13,263 |
| daily_trade_quote_metrics | 13,261 | 13,263 |
| daily_spread_range_metrics | 38,163 | 37,944 |

- **Bronze and staging.** Two discovery entries per feed, including the unchanged November entry. Paths, revisions, December run ID and counts matched. Zero corrupt or rescued rows, missing ticker/SIP/sequence fields, duplicate flags, event-key conflicts, unresolved corrections or session classification errors. November per-ticker staging counts, regular counts and comparison or quote eligibility matched earlier controls.
- **Intervals.** Latest state signatures by ticker matched staging, with no gaps, overlaps, broken durations, invalid measure leakage or sequence reversals. December retained 242,421 invalid intervals. Five tickers lacked regular states on each date. All prior November per-ticker interval summaries matched.
- **Comparisons.** Every eligible key survived once with unchanged price, size and sequence. No future matches, invalid classifications or unmatched measure leakage. November status, class and band summaries matched prior controls. December had 113,974,035 matches and 136,475 unmatched (127,041 invalid states, 4,559 tied timestamps and 4,875 with no preceding state).
- **Gold.** Schemas, ticker universes, 390 consecutive minutes per ticker, daily totals, quote durations, rolling warm-up and gap behavior, class shares and spread ranges passed. December had 122,727,768 volume-eligible trades, 15,433,110,973.667209 shares and 822,530,199,876.229871116743 USD. The 1,467,223 defined volatility observations reconciled to independent windows.
- **Historical controls.** November per-ticker Gold checks matched the saved Phase 8 results. For each view pre/post counts and summed row hashes of non-double columns agreed. Double counts, sums and ticker-weighted sums agreed within 1e-9 relative or 1e-10 absolute tolerance. These checks provide evidence of logical equivalence without claiming byte identity.

## Day-over-day and dashboard

Independently recomputed changes from daily Gold by ticker using decimal volume ratios and subtraction of consecutive relative spreads. Zero discrepancies. All November comparisons were null. December showed 12,939 volume changes and 13,217 spread changes. Seven tickers lacked November rows, 317 had zero prior volume, and 46 lacked a comparable spread including missing predecessors.

The [dashboard](../dashboards/market_review.json) stays unpublished. Each page has its own trading date selector defaulting to December 1. The Gold refresh label reflects this two-day build at 21:46 Eastern on December 13 and is maintained manually. Both dates passed SQL and UI checks. NVDA December volume changed by −4.5153% and relative spread by +0.0832 bp. November showed N/A. Both sessions ran from 09:30 to 15:59 Eastern by minute. NVDA unmatched counts switched from 2,190 to 1,300. The serverless SQL warehouse returned to STOPPED.

## Billing

No billing rows had posted for this update when checked in system.billing.usage using UTC usage date 2026-12-14 and the update ID above. Net DBUs and charges remain pending. Task seconds are not DBUs. Keep any list price estimate separate from invoiced cost and interactive validation.
