# Business requirements

[Overview](00_project_overview.md) · [Project specifications](../project_specifications.md)

## Business purpose

Trading operations analysts at an investment management firm review the previous trading day's U.S. equity activity and liquidity ahead of their 12:15 p.m. Eastern meeting. The internal Databricks AI/BI dashboard must let them:

- Identify securities with significant changes in activity versus the previous trading day. Show the measured change without claiming statistical significance or a historical anomaly.
- Compare securities and intraday periods to identify favorable and unfavorable liquidity conditions for future trading plans.
- Compare public trade prices with the prevailing top-of-book quote at **trade report time**. A SIP timestamp measures receipt by the Securities Information Processor. These comparisons cannot establish the firm's execution quality, slippage or the quote at the actual execution instant.

## Delivery

Publish the previous trading session once per new trading day through an internal Databricks AI/BI dashboard. Daily batch processing fits the analysts’ review schedule. Target noon Eastern for the 12:15 p.m. meeting. Measure the provisional 60-minute processing target separately.

## What the analyst sees

- **Daily Market Overview** compares the selected session with the previous trading day. If volume doubles from an unusually quiet day, that alone does not establish unusual volume relative to a longer history.
- **Intraday Liquidity Analysis** shows when trading activity, spread and displayed size changed. Users can assess spread alongside the percentage of time a usable quote existed.
- **Trade-Quote Analysis** shows how reported prices relate to the prevailing bid, ask and midpoint. Always display match coverage so the user knows how many trades the results describe.

## Reading the numbers

All three pages use both feeds. Display the published trading date, refresh time, units and applicable coverage. Use `NULL` for undefined ratios, missing reference values and absent price observations. Report percentages on a 0–100 scale for shares of a population. Percentage changes may be negative or exceed 100%. One basis point (bp) equals 0.01 percentage points.

## Page 1 — Daily Market Overview

**One row per ticker per trading date** in `daily_market_metrics`. Compare trading activity and time-weighted liquidity with the previous trading session.

| Metric | Definition |
| --- | --- |
| Trade count | Count surviving volume-eligible economic trades once each. |
| Trading volume | Sum eligible sizes in shares, including fractional shares. |
| Dollar volume | Sum `price × size` in USD over that same population. |
| Volume-weighted average price (VWAP) | Dollar volume divided by trading volume, in USD per share. |
| Volume change (%) | `100 × (current volume − previous volume) / previous volume`. |
| Average spread and relative spread | Time-weighted averages of quote-level spreads in USD per share and bp respectively. |
| Average bid and ask sizes | Time-weighted displayed shares on each side. |
| Relative spread change (bp) | Current time-weighted relative spread in bp minus the previous trading day's value in bp. A move from 2 to 3 bp is +1 bp. |
| Valid quote coverage (%) | `100 × valid quote duration / applicable session duration`. |

Use the calendar's immediately preceding trading date for the same ticker. Never skip back to an older available observation. Return `NULL` for a missing comparison or a zero divisor. November 30 has no prior session in this dataset. Identify comparisons between sessions of unequal length, including early closes.

## Page 2 — Intraday Liquidity Analysis

**One row per ticker, trading date and session minute** in `intraday_market_metrics`. Identify periods of higher or lower activity and liquidity.

- Generate the complete minute grid for the daily universe. Each bucket starts at `minute_start` and ends at the next minute or session close, whichever is earlier. A regular full day has 390 minutes.
- Show count, volume, dollar volume, VWAP, time-weighted absolute and relative spreads, bid and ask sizes, and valid quote coverage using the daily definitions at minute grain. Use actual bucket duration for the coverage denominator.
- **Five-minute rolling volume** sums the current minute and four preceding clock minutes within the session. Empty minutes remain present. Resolve initial partial windows in Phase 8.
- **15-minute rolling VWAP return volatility** uses the sample standard deviation of consecutive one-minute log returns, `ln(VWAP_t / VWAP_previous_minute)`, without annualization. Both observations must be present and positive. Do not bridge gaps or substitute zero returns. The proposed complete-window policy requires 15 valid returns from 16 consecutive prices. Validate coverage in Phase 8.
- Reset both rolling windows at session boundaries. Do not carry a previous session's values into the open.

## Page 3 — Trade-Quote Analysis

**One row per ticker and trading date** in `daily_trade_quote_metrics`, with a separate breakdown by spread range in `daily_spread_range_metrics`. Describe trade prices relative to the quote at SIP report time.

| Metric | Population and calculation |
| --- | --- |
| Eligible, matched and unmatched counts | Start with comparison-eligible trades. Retain every such trade exactly once. |
| Match and unmatched rates (%) | `100 × respective count / comparison-eligible count`. |
| Average prevailing spread, USD and bp | Arithmetic mean of each matched trade's prevailing absolute and relative spread. Each matched trade has equal weight. |
| Average absolute midpoint deviation | Mean of `abs(trade price − midpoint)` in USD per share over matched trades. |
| Average normalized midpoint deviation | Mean of `10,000 × abs(trade price − midpoint) / midpoint` over matched trades. Normalize each observation before averaging. |
| Price classification percentages | `100 × class count / matched count` for each of the five classes in [the matching rules](02_business_rules_and_data_quality.md). |
| Trade count, volume and average size by spread range | Group matched trades by prevailing relative spread. Sum shares and divide by the bucket's trade count for average size. |

A trade may contribute to activity while being ineligible for comparison. Explain the difference between these populations. Exclude unmatched trades from quote-dependent statistics. Return `NULL` for percentages or averages with no denominator.

## Example interpretation

If yesterday’s relative spread was 2 bp and today’s was 3 bp, the daily change is **+1 bp**. If today’s coverage is only 10%, that spread describes just one tenth of the session. Review coverage before drawing a conclusion about the full day.

---

[← Tick Data Lakehouse overview](00_project_overview.md) · [Business rules and data quality →](02_business_rules_and_data_quality.md)
