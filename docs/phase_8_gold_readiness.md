# Phase 8 · November 30 Gold profiling and development

V1 code `c8067f6` on the existing serverless SDP pipeline. [Definitions](../pipelines/gold/definitions.py) register four materialized views in `tick_data_lakehouse.sdp_gold`. [Transformations](../pipelines/gold/metrics.py) use the accepted November 30 calendar entry and filter all Silver reads to that date. No dashboard, orchestration, additional dates or Gold refresh. The [project specification](project_specifications.md#phase-8--profile-and-implement-gold) governs acceptance.

## Serving grains and dependencies

| View | Grain | Expected November 30 rows | Inputs |
| --- | --- | ---: | --- |
| intraday_market_metrics | ticker, date, minute_start | 5,171,790 | Staging ticker union, volume-eligible staged trades and valid quote intervals |
| daily_market_metrics | ticker, date | 13,261 | Intraday additive components |
| daily_trade_quote_metrics | ticker, date | 13,261 | Daily market keys and comparison-eligible trades with quote outcomes |
| daily_spread_range_metrics | ticker, date, spread_range | Populated matched buckets only | Matched trades with quotes |

Keep all observed tickers, including 300 quote-only symbols and five without any regular quote. The two ticker-day tables retain these symbols. Empty spread buckets have no row. Never join bucket rows to ticker-day totals and sum repeated totals.

## Decisions for review

- A known empty minute has zero trades, shares and dollars and null VWAP. Absent usable quotes give zero valid time and coverage with null liquidity averages. Locked eligible states contribute time with zero spread. Zero candidates give null match rates. All-unmatched candidates give 0% matched and 100% unmatched, with null class percentages and comparison averages.
- Require five clock minutes before reporting rolling shares. The first four values are null. Use 15 consecutive log returns from 16 consecutive positive minute prices for sample volatility, without annualization. Use component ratios before serving VWAP rounding. Missing prices break the chain. Windows partition by ticker and date.
- Retain all five provisional relative-spread ranges in Silver order. [Phase 7B](phase_7_trade_quote_results.md) already reconciled all 112,641,565 matches across them. Each range has over 16 million trades. No new range scan.
- For combined selections, sum shares, dollars and counts. Recompute VWAP from totals. Weight liquidity by valid ticker-nanoseconds and coverage by scheduled ticker-nanoseconds. Weight comparison measures by matched trade count, rates by candidate count, class percentages by matched count and bucket sizes by bucket count. Do not average precomputed rates, VWAPs or rolling statistics. Pooling different tickers' prices needs explicit labeling.
- Both day-over-day fields are typed null for the only admitted trading date. Phase 9 must add previous-calendar-session matching before new dates. Use actual session lengths, flag unequal sessions and compare raw volumes without implicit normalization. Do not substitute an older date or divide by zero.

## Evidence and expansion

One narrow read-only staging query (`5b62666a-d07a-457c-8dfe-25ca1e50f39c`, 2.116 s, 988,655,963 bytes read) used the [Phase 6 sample](phase_6_silver_intermediate_profiling.md). Deduplicate ticker-minute presence among volume-eligible trades, group consecutive minute indices by minute minus row number and sum max(run length − 15, 0). Only per-symbol counts returned. The sample deliberately overrepresents sparse names. These are diagnostics, not full-day estimates.

| Regular quote activity | Tickers | Scheduled minutes | With volume | Complete volatility windows |
| --- | ---: | ---: | ---: | ---: |
| None | 5 | 1,950 | 1 | 0 |
| Sparse | 240 | 93,600 | 19,915 | 629 |
| Mid | 120 | 46,800 | 24,056 | 12,124 |
| Active | 30 | 11,700 | 8,900 | 6,978 |
| Busy | 5 | 1,950 | 1,929 | 1,612 |
| Peak | 1 | 390 | 390 | 375 |
| Total | 401 | 156,390 | 55,191 | 21,718 |

Only 115 symbols produced at least one complete volatility window. Sparse names may show extensive null volatility. Showing missing observations avoids fabricating returns.

Aggregate trade and liquidity contributions independently before joining the grid. Only eligible intervals cross minute boundaries. Generate minute starts from the first overlapping minute through end minus one nanosecond. Weight each measure by the clipped overlap in integer nanoseconds. No ticker-day cross product with every interval and no persisted interval fragments. From [Phase 7A](phase_7_quote_interval_results.md), 493,972,934 positive eligible intervals plus at most 389 internal boundaries for each of 13,232 symbols with usable time yields **at most 499,120,182 pieces**. This is a bound, not measured execution.

Preserve for benchmarking the [staging spill and repeated reads](phase_5_staging_results.md), [78.95× sparse expansion and 144,099,816 long-interval memberships](phase_7_quote_interval_results.md), and [actual range strategy, operator growth, shuffle spill and task times](phase_7_trade_quote_results.md). No Silver code, tuning or refresh changes.

## Precision, rollups and tests

[Fixture suite](../tests/gold_fixtures.py) passed on Connect using `.venv-tick-connect/bin/python -Bu tests/gold_fixtures.py`. Seven synthetic tickers produced 2,730 unique minutes, seven daily rows per ticker-day table and five populated bucket rows. Cases include unmatched-only, no trades, no quotes, zero spread, a full-session quote, fractional shares, a one-nanosecond overlap on either side of a minute boundary, exact minute ends, excluded activity, all classes, unequal volume and duration weights, rolling gaps and restart, and null prior-day comparisons. The 50% example yielded 0.03333333 USD. Daily VWAP for 10 shares at 100 and 90 at 110 was 109.

- Preserve volume as DECIMAL(30,6), dollars as DECIMAL(38,12), spread × ns as DECIMAL(38,7), and each size × ns as DECIMAL(38,0). Cast before multiplying. Observed maximum ask size times session duration is 84,918,600,000,000,000,000 share-ns, beyond signed BIGINT. A single overlap fits 11 decimal digits. At the observed maximum ask price the daily spread-time bound is below 2.26 × 10^19 USD-ns.
- For each DECIMAL(24,8) average, scale the nonnegative numerator by 10^8, divide integrally and use the remainder for half-up rounding. This avoids intermediate division scale loss. The working DECIMAL(28,12) dollar numerator fits the accepted 815,654,724,835.553783959927 USD total. DECIMAL(28,7) fits the spread-time bound. Recheck value bounds for new sessions. All 2,008 synthetic ratios matched a 60-digit Python Decimal reference, including small fractions, half ties, zero divisors and large sums.
- Additive comparison fields are matched_volume DECIMAL(30,6), prevailing_spread_sum and absolute_midpoint_deviation_sum DECIMAL(30,7), relative_spread_bps_sum and absolute_midpoint_deviation_bps_sum DOUBLE. The latter two sum already normalized measures. No additional business metrics or persisted datasets.
- Require exact counts, decimal sums and nanosecond totals. Compare served decimal ratios at eight places. For DOUBLE comparisons use the larger of 1e-10 absolute and 1e-9 relative tolerance, investigate larger differences. Compare volatility only where both windows are defined. Never coerce a missing value to zero for reconciliation.

## SDP validation and remaining checks

Only the Gold source file was added to the existing pipeline. All other settings matched. Validation-only update `4996660d-12b1-420b-8451-fadcda3d3126` completed in 45.778 seconds. All four dependency sets and schemas matched (20 intraday, 19 daily market, 26 daily comparison and 7 range columns). The pipeline returned to IDLE with an empty Gold schema. Spark sessions stopped. No billing amount inferred from timing.

The dry run predicted complete recomputation for intraday_market_metrics and daily_trade_quote_metrics. Both reported `PLAN_NOT_DETERMINISTIC` on `Sum: FloatPrecision`. Parallel floating-point sums can vary in their last digits. Keep the specified DOUBLE components and review actual maintenance costs when adding dates. The planner predicted append-only for daily_market_metrics and daily_spread_range_metrics. These forecasts do not establish actual first-build or incremental behavior.

**Execution awaits approval.** Select only the four Gold views for a normal update. Verify upstream isolation and record actual maintenance, I/O, spill, time and billing. Reconcile all ticker-minute keys, 121,524,427 activity trades, 15,551,964,899.435016 shares, the dollar control above, 305,708,538,409,552,528 valid ticker-nanoseconds and 310,307,400,000,000,000 scheduled ticker-nanoseconds. Recheck the 401-symbol gap controls and null comparisons. Require 112,823,561 candidates, 112,641,565 matches, 181,996 unmatched, correct class and bucket totals and matched-volume equality per ticker. Confirm all remaining [Phase 8 acceptance criteria](project_specifications.md#phase-8--profile-and-implement-gold) before dashboard work.
