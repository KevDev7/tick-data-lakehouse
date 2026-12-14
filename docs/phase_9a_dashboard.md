# Phase 9A · November 30 dashboard review

[Open the Databricks AI/BI draft](https://dbc-db4387fa-f176.cloud.databricks.com/sql/dashboardsv3/01f1f763327e17f1ab700417599ad05d?o=7474648563362691) · [Dashboard definition](../dashboards/market_review.json) · [Gold controls](phase_8_gold_results.md)

The draft passed the November 30 checks below. The saved JSON is the serialized dashboard read back from Databricks. The workspace draft remains unpublished, with no schedule or permission changes. Opening it can start the SQL warehouse.

## What to check

| Page | Check | Observed |
| --- | --- | --- |
| Daily Market Overview | Start with all tickers. Compare daily activity to Gold. | 13,261 distinct symbols, 121,524,427 trades, 15,551,964,899.435016 shares and 815,654,724,835.553783959927 USD. Both changes showed N/A for every ticker. |
| Daily Market Overview | Check coverage on the rendered card. | 98.52%, from summed valid duration divided by summed session duration across the selection. |
| Intraday Liquidity Analysis | Use NVDA, the default. | 390 minutes from 09:30 through 15:59 ET, 2,672,910 trades, 386 five-minute volumes and 375 volatility observations. Volatility uses basis points for display so small returns remain visible. |
| Intraday Liquidity Analysis | Switch to BOW. | All 390 minutes remain. Zero trades and volume, 386 complete rolling windows of zero volume, no VWAP or volatility observations. |
| Trade-Quote Analysis | Check NVDA at SIP report time. | 2,556,887 matched plus 2,190 unmatched equals 2,559,077 eligible. The match rate was 99.9144%. Five price classes total 100% within rounding. Five spread bands reconcile to the matched count. |
| Trade-Quote Analysis | Check BOW with no comparison population. | SQL returned zero eligible, matched and unmatched counts, undefined rates, averages and class shares, and no populated spread ranges. |

Reviewed all three pages in the UI and exercised the intraday ticker selector. Tested the underlying dashboard queries separately, including BOW trade comparisons. Formatted table fields show N/A for unavailable observations. Numeric visuals retain nulls or empty results. Cards can abbreviate counts. Use the detail tables for exact trade counts. Formatted text columns sort as text.

## Scope and compute

Six read-only datasets query the four existing sdp_gold views. The daily page supports multiple tickers. The detail pages use separate single-ticker parameters and share a symbol list from daily Gold. No pipeline runs, source reads, new tables, additional dates or orchestration.

The captured warehouse history starting December 13 at 21:06 ET included 25 completed dashboard statements (271,956,809 reported read bytes) and 26 completed CLI statements (96,707,252 reported read bytes). Both groups reported zero disk spill. This includes iterative development checks, not the cost of a single dashboard visit. DBUs and billed cost were not verified. The previously stopped warehouse was confirmed STOPPED after validation.

The November 30 session and the December 13 21:01 ET Gold completion label are fixed to the accepted snapshot. Query execution time is separate. Before displaying a second session, update the date controls, Eastern minute origin and refresh label and verify both changes. The initial refresh strategies and floating-point findings remain in the Phase 8 report for subsequent comparison. Phase 9B has not started.
