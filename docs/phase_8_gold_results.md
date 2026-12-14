# Phase 8 · November 30 Gold execution and acceptance

**All four Gold views passed the [Phase 8 checks](project_specifications.md#phase-8--profile-and-implement-gold) for November 30, 2026.** V1 serverless SDP with Photon, Git revision `fe76134`. One normal [pipeline update](https://dbc-db4387fa-f176.cloud.databricks.com/pipelines/792fdda7-8282-48d6-a537-1d48f9e55392/updates/9e36d9a2-e51a-4206-8203-d95a5748aeb1?o=7474648563362691) selected the four Gold views. No full refresh, checkpoint reset, retry, tuning, extra date, dashboard or orchestration. No pipeline warnings or errors. The pipeline returned to IDLE.

## Execution

Update `9e36d9a2-e51a-4206-8203-d95a5748aeb1` ran from December 13 at 19:59:35.232 to 20:01:01.807 Central, **86.575 seconds** including startup and planning. Flow times span RUNNING to COMPLETED. The first two overlapped. Metrics come from the four completed REFRESH statements. Shuffle is network bytes sent between executors. Remote write bytes are separate from local disk spill.

| View | Rows | Flow s | Statement s | Read bytes | Remote write bytes | Shuffle bytes | Spill bytes | Task s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| intraday_market_metrics | 5,171,790 | 31.311 | 31.595 | 3,717,168,513 | 229,632,600 | 357,335,861 | 0 | 182.093 |
| daily_spread_range_metrics | 38,163 | 22.334 | 22.453 | 247,275,651 | 1,036,579 | 0 | 0 | 15.556 |
| daily_market_metrics | 13,261 | 4.392 | 4.424 | 115,588,511 | 1,986,779 | 1,183,644 | 0 | 2.922 |
| daily_trade_quote_metrics | 13,261 | 4.821 | 4.876 | 1,102,719,111 | 1,378,564 | 10,451,679 | 0 | 23.456 |
| **Total** | | | | **5,182,751,786** | **234,034,522** | **368,971,184** | **0** | **224.027** |

Aggregate Photon task time was 220.273 seconds. Task time overlaps across workers. The separately timed initial Bronze, staging, intervals, matching and Gold builds total 1,657.592 seconds (27 min 37.592 s). Separate startup costs and the absence of an orchestrated run limit this comparison. The 60-minute SLA remains unverified.

| Target | REFRESH statement | Validation-only forecast | Actual first build |
| --- | --- | --- | --- |
| Intraday | `01a27247-7ef1-7e80-9791-5e06eb3d5272` | Complete recomputation | Complete recomputation |
| Spread range | `01a27247-7ef1-72c7-8d60-3c40c9326e6f` | Append-only | Complete recomputation |
| Daily market | `01a27248-02b4-72e4-937f-4094fe9fe0fb` | Append-only | Complete recomputation |
| Daily trade–quote | `01a27248-153f-70b0-b4cf-cc7e81ec70a0` | Complete recomputation | Complete recomputation |

Every view reported FIRST_COMPUTATION. The planner separately identified PLAN_NOT_DETERMINISTIC (`Sum: FloatPrecision`) for window-based intraday maintenance and row-based trade–quote maintenance, consistent with [readiness](phase_8_gold_readiness.md). Preserve the DOUBLE sums and compare reuse, recomputation, numerical variance and cost when a later date is approved. The first build cannot establish incremental behavior. Retain the [Silver matching and expansion findings](phase_7_trade_quote_results.md#physical-plan-and-measured-expansion) for later benchmarking.

## Acceptance evidence

Two Gold validation statements used the saved Silver controls. Full checks cover the materialized outputs. Underlying market events were not reprocessed for acceptance.

- **Grain.** All four schemas and keys matched. Both ticker-day views contain exactly the full 13,261-symbol universe once each, including all 300 quote-only tickers. Every symbol had all 390 ordered minutes starting at 09:30 through 15:59 Eastern, with no missing, misaligned or duplicate minute and no other date. All 38,163 populated spread buckets were unique by ticker, date and range and had the correct sort order.
- **Activity and precision.** All 121,524,427 eligible trades, **15,551,964,899.435016 shares** and **815,654,724,835.553783959927 USD** matched [Silver staging](phase_5_staging_results.md) exactly. Every daily count, share, dollar and exact liquidity component agreed with its minute sum. Shares and rolling volume retained DECIMAL(30,6), dollars DECIMAL(38,12), spread-time DECIMAL(38,7), and each size-time DECIMAL(38,0). Checked DECIMAL(24,8) ratios using exact numerator residuals within the half-up rounding interval. DOUBLE comparisons used the larger of 1e-10 absolute and 1e-9 relative tolerance. Zero discrepancies.
- **Liquidity.** All daily valid durations matched [interval controls](phase_7_quote_interval_results.md) per ticker, totaling 305,708,538,409,552,528 of 310,307,400,000,000,000 ticker-nanoseconds (98.5180%). Valid and scheduled time, weighted measures and coverage reconciled. No out-of-range coverage. All 29 symbols without valid quote time had zero coverage and null averages. No volume or spread change was populated.
- **Empty minutes and windows.** 2,585,848 minutes had activity and 2,585,942 had zero activity and null VWAP. 319 tickers had no eligible activity. Verified every rolling volume and sample volatility against the clock grid using component VWAPs, lagged returns and window counts. First four rolling volumes were null per ticker. There were 1,469,434 defined volatility values (28.41% of minutes) across 6,176 symbols. The 401-symbol sample reproduced 55,191 active minutes and 21,718 complete windows across 115 symbols. No missing prices were bridged.
- **Trade comparisons.** All 112,823,561 candidates reconciled to 112,641,565 matched and 181,996 unmatched trades. Candidate counts agreed with saved per-ticker controls. Bucket counts and **14,865,173,263.500440 matched shares** agreed with the comparison table per ticker. Matched shares never exceeded activity shares. Verified rates, class percentages, comparison measures and bucket averages. The 335 symbols without candidates had null rates. Another 36 had candidates but no matches, with zero match rates. All 371 without matches had null comparison averages and class percentages.

Independent marginal totals matched [Phase 7B](phase_7_trade_quote_results.md) exactly. The two distributions below are separate.

| Price class | Trades | Spread band (bp) | Trades |
| --- | ---: | --- | ---: |
| At bid | 20,616,399 | [0, 2) | 24,635,747 |
| At ask | 19,849,993 | [2, 5) | 27,930,783 |
| Inside spread | 65,723,752 | [5, 10) | 21,067,623 |
| Outside spread | 4,140,101 | [10, 20) | 16,744,276 |
| At locked price | 2,311,320 | ≥20 | 22,263,136 |

## Isolation and billing

All six upstream flows were explicitly EXCLUDED. Bronze table IDs, Delta versions (both 2) and exposed Auto Loader file states matched before and after. Catalog IDs and update timestamps were identical for all six inputs. Silver verification used catalog metadata, event logs and refresh history, without direct access to backing Delta versions. No upstream refresh occurred. All Connect sessions stopped.

| Separate validation statement | Duration | Bytes read | Task seconds | Spill bytes |
| --- | ---: | ---: | ---: | ---: |
| Market and windows `721a5278-80ef-4b56-89ce-48de78447f61` | 4.466 s | 231,934,380 | 14.077 | 0 |
| Comparisons and ranges `28a7438c-e56a-43e9-9b72-1545e8eaee7a` | 0.758 s | 2,368,552 | 0.382 | 0 |

The initial billing query returned no posted update rows. **Gold DBUs and actual USD charges are pending.** Use UTC usage date 2026-12-14, workspace 7474648563362691 and the Gold update ID above. Record corrected net DBUs and label list-price estimates separately from invoice costs, credits, discounts and interactive checks. The existing billing follow-up includes this update.
