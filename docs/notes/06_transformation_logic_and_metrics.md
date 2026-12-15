# Transformation logic and metric calculations

[Overview](00_project_overview.md) · [Project specifications](../project_specifications.md)

Follow one session from the pair of source files to the four Gold tables. Use the [eligibility rules](02_business_rules_and_data_quality.md) before computing totals.

## Bronze ingestion and lineage

1. Select the date and confirm both expected objects. Derive `trading_date` from the source filename and verify it against the requested date and path.
2. Read gzip CSV directly with headers, explicit string fields and quote-aware parsing. Preserve field order, original text, empty-field semantics, all source rows and all sessions. Apply no business filtering or event deduplication.
3. Capture path, source revision, ingestion run, date and ingestion time. Retain `_rescued_data` for unexpected fields and schema mismatches. Separately account for malformed CSV, schema drift, later cast failures and business exclusions. String ingestion alone cannot validate numeric contents.
4. Track ingested files so an unchanged replay does not duplicate rows. Distinguish an identical replay from a new revision at the same path. Checkpoint state alone cannot establish revision identity. Design that distinction before ingestion and defer replacement testing beyond V1.
5. Establish source counts from independent baselines or trustworthy control totals where available. Capture ingestion counts without routinely decompressing each input a second time just to count it.

### November 30 reconciliation

Use the [independent November 30 baseline](../nov30-exploration.md) for the profiled source revisions. Compare counts, ticker coverage, nulls and sample values. The [unchanged replay](../phase_3_bronze_acceptance.md) added zero rows.

| Check | Trades | Quotes |
| --- | ---: | ---: |
| Source rows | 130,005,065 | 557,809,535 |
| Source columns before metadata | 13 | 14 |
| Distinct tickers | 12,961 | 13,261 |
| Null conditions | 30,274,364 | 993 |
| Null indicators | Not applicable | 53,585,760 |

**Accept when** the original 687,814,600 rows reconcile, all 12,961 shared symbols and 300 quote-only symbols are accounted for, and no unexplained parsing loss or changes remain. Verify values such as `12,37` in one conditions field, `0.882840` as text and `1796029249767148748` intact. An unchanged rerun adds no duplicate rows. Investigate a changed revision separately before applying historical totals to it.

## Standardize staged events

1. Convert numeric fields, retain failed conversions and preserve the SIP clock. Parse arrays inside their original CSV fields. Assign the session using the calendar.
2. For trades, identify verified duplicates, reconcile cancellations and corrections, then determine validity, volume eligibility and comparison eligibility. Compute `dollar_value = price × size` with decimals.
3. For quotes, classify each state and determine eligibility. Keep invalid updates in order so they still end the prior quote.

## Quote intervals and time weighting

Build `int_quote_intervals` once for both liquidity and trade matching.

1. Begin uncovered at the session open. Never carry in pre-market state or backfill from a future quote. Order all in-session updates, including invalid ones, within trading date and ticker by original BIGINT SIP nanoseconds then verified ascending quote sequence. At a tied instant the highest sequence sets the following state. Block acceptance on unresolved sequencing.
2. End each state at the next update or the session close for the final state. Keep only positive intervals `[start, end)` after determining the next update. Invalid states interrupt coverage until a new eligible update. Respect explicit invalidations during interruptions. Never infer halts or expiry from silence alone. Without regular updates the entire session is uncovered.
3. Calculate `spread = ask − bid`, `midpoint = (ask + bid) / 2` and `relative_spread_bps = 10,000 × spread / midpoint` for usable quotes. Undefined calculations return `NULL`.
4. Store effective intervals. For each intersecting minute, compute `overlap_ns = max(0, min(end, minute_end) − max(start, minute_start))` using nanosecond boundaries. Splitting a quote into permanently stored minute rows is unnecessary.
5. Sum eligible overlaps for valid duration. For each measure `x`, calculate `sum(x × eligible overlap_ns) / sum(eligible overlap_ns)`. Weight quote-level relative spreads directly. Invalid and uncovered periods contribute no weight. Keep their absence visible through coverage.

**Acceptance example.** In a 60-second minute, a $0.02 spread for 10 seconds, a crossed market for 30 seconds and a $0.04 spread for 20 seconds yield 50% coverage and a time-weighted spread of approximately $0.03333. The first spread ends as soon as the crossed quote arrives.

## Attach one quote state per trade

Evaluate a left point-in-interval join from comparison-eligible trades to intervals. Require the same ticker and trading date and `quote_start_ns ≤ trade_timestamp_ns < quote_end_ns`. An exact cross-feed timestamp tie is ambiguous and remains unmatched. Never fall back through an invalid quote.

- Quote age in nanoseconds = trade SIP time − original quote SIP time.
- Absolute midpoint deviation = `abs(trade_price − quote_midpoint)`.
- Normalized deviation in bp = `10,000 × absolute_midpoint_deviation / quote_midpoint`.
- Use the [five price classes](02_business_rules_and_data_quality.md#matching-trades-to-quotes) and assign one spread range per matched trade. Preserve unmatched rows with a reason.

## Gold aggregation and rollups

Aggregate surviving trades and eligible quote overlap contributions independently to ticker-minute grain before combining them on the complete grid. This prevents a many-to-many multiplication of activity and duration. Derive daily market metrics from minute components wherever the populations and session rules coincide. Reconcile any separately included auction components explicitly.

Sum counts and volumes. Recompute VWAP from summed dollars and shares. Recompute liquidity from summed weighted contributions and valid duration, and coverage from summed valid and applicable durations. Recompute rates from class counts and denominators. Preserve matched sums or equivalent unrounded components for trade-weighted averages. Do not average precomputed VWAPs, percentages or minute averages. Define weighting for dashboard selections spanning multiple tickers before enabling those totals.

Build both trade-quote Gold tables from `int_trades_with_quotes`. Keep ranges at their own grain so that joining them cannot silently repeat ticker-day totals.

### Minute activity and rolling windows

Generate the grid from the daily ticker union and actual session boundaries. Count eligible trades and sum their sizes and dollar values by minute. Compute `VWAP = dollar_volume / trading_volume`. Divide valid quote duration by the applicable minute duration and multiply by 100 for coverage.

- **Five-minute rolling volume** sums the current minute and four preceding clock minutes within the session. Empty minutes remain present. Leave the first four minutes null.
- **15-minute rolling VWAP return volatility** uses the sample standard deviation of consecutive one-minute log returns, `ln(VWAP_t / VWAP_previous_minute)`, without annualization. Both observations must be present and positive. Do not bridge gaps or substitute zero returns. Require 15 valid returns from 16 consecutive prices.
- Reset both rolling windows at session boundaries. Do not carry a previous session's values into the open.

For example, if 09:30 through 09:35 have volumes of 100, 50, 0, 0, 200 and 300, the 09:35 five-minute sum is **550**. The 09:30 bucket has left the window.

### Daily market metrics

| Measure | Rollup from minute components |
| --- | --- |
| Trade count, shares, dollars | Sum the corresponding minute totals over the same population. |
| VWAP | Total dollars divided by total shares. |
| Spread, relative spread and sizes | For each measure, divide summed duration contributions by total valid duration. |
| Quote coverage (%) | 100 × total valid duration / session duration. |
| Volume change (%) | 100 × (current shares − prior shares) / prior shares. |
| Relative spread change (bp) | Current time-weighted relative spread in bp minus the prior session’s value in bp. |

For example, 10 shares at $100 and 90 shares at $110 in separate minutes give a daily VWAP of $109. Averaging the two minute prices would give $105 and ignore the larger trade.

Use the preceding trading date from the calendar. If its data is absent, leave the comparison null. Return null on any zero denominator.

### Daily trade comparisons and spread buckets

- Count comparison-eligible, matched and unmatched trades. Divide each outcome count by comparison-eligible count and multiply by 100 for its rate.
- Average absolute spread, relative spread, dollar deviation and normalized deviation over matched trades. Compute each trade's normalized value before taking the mean.
- For each class, calculate `100 × class_count / matched_trade_count`. With matches, percentages sum to 100% within rounding.
- Group matched trades separately by ticker, date and spread range. Count trades, sum shares and divide shares by count for average trade size. Reconcile bucket counts and volume to the matched population.

## What to check before comparing runtimes

Verify Gold key uniqueness, trading totals, duration-weighted metrics, matching counts, null behavior and correction outcomes across both implementations and all tested configurations. Compare decimal results at the agreed precision and floating-point outputs within documented tolerances. See the [full phase checks](../project_specifications.md#7-development-and-acceptance).

---

[← Physical table schemas and column definitions](05_physical_table_schemas.md) · [Back to overview](00_project_overview.md)
