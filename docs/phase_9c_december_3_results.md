# Phase 9C · December 3 final V1 incremental experiment

[Pipeline update](https://dbc-db4387fa-f176.cloud.databricks.com/pipelines/792fdda7-8282-48d6-a537-1d48f9e55392/updates/e81e0534-dc27-4c6d-adfe-e1d6490e65aa?o=7474648563362691) · [December 2 baseline](phase_9c_december_2_results.md) · [Source manifest](../pipelines/bronze/source_manifest.py)

**Bronze appended December 3 only. SDP fully recomputed all eight downstream views even with unchanged transformation code.** This run isolates the effect of adding the fourth trading date more clearly than December 2. It does not establish which plan would be fastest or cheapest under other input sizes or implementations.

## Experiment controls

- Commit `a8d4024` added only the December 3 pair to the manifest. Compared with the [December 2 execution code](https://github.com/KevDev7/tick-data-lakehouse/compare/ec3fa85...a8d4024), the Silver and Gold files and business rules were identical. Preflight verified eight distinct flow names and paths. Both Bronze IDs, version 4 snapshots and six discovery entries matched the prior run.
- All eight S3 metadata checks matched before and after. December 3 trade fingerprint `cd296cda8689ed0fe38a90cfed8d40e4ed39a07039bc07c8f426ec65bb2023eb`, quote fingerprint `209229ad1fe360ed31a38c1e89b47bef6bdc1b741be21ca3b192e69520977539`. Only the ingestion UUID changed in pipeline settings, to `12fcf188-2a86-47d6-9527-fba4aba33b34`.
- One normal unselected serverless Photon update `e81e0534-dc27-4c6d-adfe-e1d6490e65aa` ran December 13, 2026 from 21:46:01.040 to 22:11:43.193 Central, **25 minutes 42.153 seconds**. All 16 flows completed. All 117 pipeline events were informational. The pipeline returned to IDLE. No full refresh request, checkpoint reset, retry, tuning, December 4 admission, replacement, replay test or orchestration. Timing covers pipeline execution only.

## Query fingerprints and maintenance

The planning events reported zero QUERY_FINGERPRINT_CHANGED issues versus five in the previous run. This checks SDP's change diagnostics, not direct equality of undisclosed hash values. Each planner entry selected COMPLETE_RECOMPUTE. The output row counts include the three historical dates. All plans recognized changed input data.

| Materialized view | Output rows | Reported reason for rejecting incremental maintenance |
| --- | ---: | --- |
| daily_market_metrics | 53,069 | Floating-point nondeterminism (ROW_BASED) |
| daily_spread_range_metrics | 151,011 | Cost model (GROUP_AGGREGATE) |
| daily_trade_quote_metrics | 53,069 | Floating-point nondeterminism (ROW_BASED) |
| int_quote_intervals | 1,852,140,985 | Cost model (WINDOW_FUNCTION) |
| int_trades_with_quotes | 444,531,232 | Cost model (ROW_BASED) |
| intraday_market_metrics | 20,696,910 | Floating-point nondeterminism (WINDOW_FUNCTION) |
| stg_quotes | 2,121,444,509 | Cost model (ROW_BASED) |
| stg_trades | 515,743,438 | Cost model |

The cost model rejected alternatives for five views. The three remaining Gold plans flagged PLAN_NOT_DETERMINISTIC with FloatPrecision. These are maintenance diagnostics, not failed accuracy checks. No transformation was rewritten to influence the planner.

## Resource consumption

Completed REFRESH statements only. Network bytes sent represent shuffle. Remote writes exclude local spill. Task time spans parallel workers and is not elapsed time or DBU consumption. Historical Bronze flows each reported zero read and write bytes. Validation and dashboard queries are separate.

| Flow | Statement s | Read bytes | Remote write bytes | Shuffle bytes | Disk spill bytes | Task s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| trades_20261201 | 7.623 | 0 | 0 | 0 | 0 | 1.996 |
| trades_20261202 | 5.976 | 0 | 0 | 0 | 0 | 1.154 |
| trades_20261130 | 5.304 | 0 | 0 | 0 | 0 | 1.110 |
| quotes_20261203 | 1019.642 | 10,514,247,194 | 15,135,482,760 | 61,413,660,092 | 28,340,827,998 | 6,135.021 |
| quotes_20261202 | 4.084 | 0 | 0 | 0 | 0 | 0.473 |
| quotes_20261130 | 3.025 | 0 | 0 | 0 | 0 | 0.205 |
| trades_20261203 | 285.295 | 3,191,853,353 | 4,251,336,405 | 6,918,638,410 | 0 | 1,253.479 |
| quotes_20261201 | 3.184 | 0 | 0 | 0 | 0 | 0.173 |
| stg_trades | 359.921 | 50,345,837,686 | 22,574,005,929 | 174,928,252,149 | 0 | 11,861.134 |
| stg_quotes | 271.183 | 69,230,988,280 | 74,277,029,647 | 301,163,126,796 | 77,742,323,729 | 20,203.758 |
| int_quote_intervals | 46.640 | 40,067,596,429 | 35,876,654,313 | 97,565,907,956 | 4,126,044,053 | 4,544.883 |
| intraday_market_metrics | 47.653 | 28,567,084,290 | 905,523,649 | 9,697,310,405 | 0 | 896.979 |
| int_trades_with_quotes | 67.071 | 52,768,307,125 | 22,501,962,923 | 174,269,190,511 | 11,050,071,113 | 6,942.155 |
| daily_market_metrics | 7.820 | 685,155,444 | 5,625,616 | 15,930,352 | 0 | 11.453 |
| daily_trade_quote_metrics | 5.048 | 4,442,904,794 | 5,414,937 | 343,910,290 | 0 | 120.348 |
| daily_spread_range_metrics | 3.188 | 1,085,453,786 | 3,651,436 | 261,389,569 | 0 | 43.844 |
| **Total** | | 260,899,428,381 | 175,536,687,615 | 826,577,316,530 | 121,259,266,893 | 52,018.165 |

The December 2 update took 20m 19.045s. Elapsed time rose by 5m 23.108s, while aggregate task time went from 10.20 to 14.45 hours. Quote ingestion lasted 16m 59.642s. Quote staging accounted for 301.16 GB of shuffle and 77.74 GB of disk spill. Retain these observations for the PySpark experiments.

## Acceptance evidence

All ten tables passed under the existing business rules. December 3 contributed the following rows.

| Table | December 3 rows | Four-day rows |
| --- | ---: | ---: |
| trades | 133,168,187 | 515,743,438 |
| quotes | 589,245,184 | 2,121,444,509 |
| stg_trades | 133,168,187 | 515,743,438 |
| stg_quotes | 589,245,184 | 2,121,444,509 |
| int_quote_intervals | 497,098,727 | 1,852,140,985 |
| int_trades_with_quotes | 113,273,200 | 444,531,232 |
| intraday_market_metrics | 5,175,690 | 20,696,910 |
| daily_market_metrics | 13,271 | 53,069 |
| daily_trade_quote_metrics | 13,271 | 53,069 |
| daily_spread_range_metrics | 37,566 | 151,011 |

- **Bronze.** Both tables retained their IDs and advanced once to version 5. Delta history confirmed append mode and no removed files. The writes added 24 trade files and 118 quote files. The original discovery entries remained intact. Reused accepted historical Bronze counts and checked new rows against Delta output counts, paths, revisions and ingestion UUID. No corrupt or rescued rows or missing ticker, sequence or SIP fields.
- **Staging.** Every new row survived. No new duplicate flags, event conflicts, invalid session assignments, unknown trade codes or unresolved corrections. Three quote rows carried unknown indicator 12. WHLRL had [12, 4] and two GCO rows had [12, 2]. Both combinations already contain an outside-band indicator. All three rows remained flagged and excluded. The WHLRL invalid state lasted 46,420,368 ns. The two GCO updates shared a timestamp, so the later sequence defined the 246,724 ns invalid interval. No policy change is needed to keep those intervals ineligible. The exact meaning of 12 remains unconfirmed.
- **Intervals and matches.** December 3 had 283,292 invalid intervals and three tickers without a regular-session quote state. The last-update signatures matched staging. No broken boundaries, gaps between states, overlaps or invalid measure leakage. All 113,273,200 comparison candidates survived exactly once with unchanged sequence, price and size. There were 113,084,970 matches and 188,230 unmatched rows (179,302 invalid states, 4,550 missing prior states and 4,378 ties). No future quotes or classification errors. Checked spread bands using exact decimal cross-products, including the prior ZNB boundary cases.
- **Gold.** The complete universe had 390 consecutive session minutes per ticker. Daily and intraday counts, volume, dollar totals, quote duration, price and liquidity metrics, rolling windows, match rates, price classifications and spread ranges reconciled. December 3 totaled 121,498,692 activity trades, 16,704,402,587.809797 shares and 787,945,815,138.485038693660 USD.
- **History and changes.** No business differences in saved controls for the three earlier sessions. Compared per-ticker staging, interval, market, trade comparison and change summaries plus grouped match outcomes. Floating-point tolerances were 1e-9 relative or 1e-10 absolute. All four days passed independent change calculations. December 3 had 12,955 defined volume changes and 13,234 spread changes. Six tickers lacked a prior row and 310 had zero prior volume.
- **Dashboard.** Tested the read-only dataset SQL for all four dates, including NVDA minute and comparison checks. Updated the [unpublished dashboard](https://dbc-db4387fa-f176.cloud.databricks.com/sql/dashboardsv3/01f1f763327e17f1ab700417599ad05d?o=7474648563362691) date options, default and manual Gold timestamp. Verified the definition by readback without a browser retest. The SQL warehouse remained stopped.

## Billing and stopping point

The UTC December 14 billing query returned no posted rows for the December 1–3 updates when checked. Actual DBUs and USD costs are pending. No cost estimate is implied by task time or the planner's decisions. The pipeline elapsed time excludes validation and dashboard delivery and does not establish the end-to-end SLA.

This concludes the planned V1 daily incremental experiments. December 4, controlled replacement and further replay testing remain deferred. V1 is closed without SDP orchestration.
