# Business rules and data quality

[Overview](00_project_overview.md) · [Project specifications](../project_specifications.md)

A source row, a surviving economic trade and a trade with a usable quote are three different things. The dashboard must explain how many rows reach each population.

## Time, sessions and security coverage

- Preserve the original UTC Unix nanoseconds as `BIGINT`. Use SIP nanoseconds for event order, interval boundaries and matching. Derive reporting timestamps and minutes without using a lower-precision display timestamp as the join key.
- Use `America/New_York` and the trading calendar for daylight saving time, holidays and early closes. The normal reporting window is **[09:30, 16:00)** Eastern. Replace 16:00 with the actual close on shortened days.
- Keep extended hours in staging. Use SIP report time for regular metrics. Include eligible in-window opening and reopening prints in activity. Account for closing prints separately during reconciliation only. Never backdate closing prints, add auction tables or dashboard metrics, or include auctions in continuous price comparisons.
- Build the ticker universe from the union of relevant trade and quote symbols for the date. Preserve trade-only and quote-only tickers. Use the same universe for the minute grid and daily coverage. Confirm instrument scope before finalizing filters.
- Once both feeds are validated, a known interval with no eligible trades has zero count, shares and dollars, and `NULL` VWAP. A known interval with no usable quotes has zero coverage and `NULL` liquidity averages. A missing feed is a publication failure, never evidence of zero activity.

## Silver staging

Convert source values explicitly, preserving lineage and flagging failed conversions. Parse comma-separated codes into integer arrays after CSV parsing. Use separately versioned trade conditions, quote conditions, quote indicators and correction mappings. Null codes alone do not disqualify a row. Resolve code combinations and unknowns using the relevant mappings and profiling.

Keep one standardized row per reported event. Mark verified identical duplicate events and exclude redundant copies from calculations. Retain the evidence in staging. File replay, identical events and multiple reports about one economic trade are different cases. A repeated ID, sequence number or unchanged quote price alone does not prove duplication.

**Trades**

| Decision | Rule |
| --- | --- |
| Basic validity | Require a valid ticker and SIP timestamp, positive price and positive size. Investigate nonpositive sizes and preserve correction evidence before applying economic filters. |
| Reconciliation | Preserve originals and follow-up messages. Exclude canceled and erroneous transactions, retain the surviving corrected transaction once, and flag unresolved relationships. Reconcile across the source date before limiting analytical populations to the session. |
| Volume eligibility | Apply session, duplicate, reconciliation and consolidated trade condition rules. Use the same surviving trades for count, volume, dollar volume and VWAP. Preserve fractional shares. |
| Comparison eligibility | Evaluate suitability for comparison at report time separately. For example, an average-price transaction can add volume without representing a contemporaneous price. Apply the [approved condition mapping](../project_specifications.md#33-silver-staging). Code 27 permits activity only. Keep 31 flagged and excluded. |
| Dollar value | Multiply the decimal price by the decimal trade size before aggregation. Preserve sufficient precision through multiplication and summation. |

Massive's NYSE correction glossary distinguishes regular trades (0), corrected data at original time (1), erroneous or canceled originals (7 or 8), cancellation and error messages (10 or 11), and correction messages carrying original incorrect data (12). Verify applicability by tape and feed. For the observed 8/10 pairs, neither row contributes volume. Keeping just the latest message or only code 0 is insufficient.

**Quotes**

Require a valid ticker and SIP timestamp. Classify price and size state in the order below, then apply session, condition, indicator and duplicate rules. Sizes for these source dates are shares. Do not multiply them by 100.

| Priority | Quote state | Rule | Standard two-sided liquidity |
| --- | --- | --- | --- |
| 1 | Incomplete | Any side has missing, invalid or nonpositive price or size | Exclude and count separately |
| 2 | Crossed | Bid exceeds ask | Exclude and count separately |
| 3 | Locked | Positive bid equals positive ask | Include with zero spread when otherwise eligible |
| 4 | Normal | Positive bid below positive ask | Include when otherwise eligible |

Retain invalid state changes in the ordered quote history. A zero/zero quote is incomplete. Preserve legitimate updates even when prices repeat. Distinguish a zero TRF timestamp from a null or a usable event clock.

Quote indicator 12 remains unknown. Preserve and flag the update, exclude it from valid coverage and let it interrupt the prior state. See [December 3](../phase_9c_december_3_results.md).

Track input, duplicate, eligible and excluded row counts by date, feed and applicable population. Preserve all applicable exclusion reasons. Reconcile using distinct rows or a designated primary reason because reason counts can overlap.

## Worked example from November 30

Ticker A had two reports with trade ID `71766006314307`, sequence `2518314` and size 0.882840 shares. The first had correction code 8 and the second 10. Keep both reports for traceability. The original was canceled, so the pair contributes zero volume. A deduplication rule based only on sequence could hide that relationship.

The [source profile](../nov30-exploration.md) also found 30,274,364 null trade conditions and 44,118,752 multi-code rows. Parse quoted lists correctly and evaluate the applicable rules before deciding eligibility.

## Matching trades to quotes

Start with comparison-eligible trades. Evaluate a left point-in-interval join on equal ticker and trading date with `quote_start_ns ≤ trade_timestamp_ns < quote_end_ns`. Apply the tie policy before accepting a same-time quote. The goal is the latest preceding state, with at most one match per trade.

- Never use a future quote. Treat exact cross-feed SIP ties as ambiguous. Do not assume trade and quote sequence numbers share a common order. Flag unresolved ties as ambiguous and leave the trade unmatched.
- Evaluate the prevailing state before filtering for quote eligibility. If it is invalid, do not search backward for an older valid state.
- Calculate `quote_age_ns = trade_timestamp_ns − original quote_timestamp_ns`. Retain age evidence where available and report age distributions and match coverage. **No arbitrary age cutoff applies.** Any future limit needs a documented business or data-quality justification.
- Preserve unmatched trades with a reason, including no preceding state, invalid state or ambiguous ordering. Exclude them from comparison measures while retaining independent activity eligibility.
- For matched trades derive spread, midpoint and both deviations defined on Page 3. Classify using unrounded decimal prices. An outside-spread observation alone does not establish an error.

| Class | Predicate for trade price `p` |
| --- | --- |
| At locked price | `bid = ask = p` |
| At bid | `bid < ask` and `p = bid` |
| At ask | `bid < ask` and `p = ask` |
| Inside spread | `bid < p < ask` |
| Outside spread | `p < bid` or `p > ask`, including away from a locked price |

Assign each matched trade to one nonoverlapping spread range using unrounded relative spread in bp. Accepted ranges are `[0, 2)`, `[2, 5)`, `[5, 10)`, `[10, 20)` and `[20, ∞)`. Compare decimal cross-products at the boundaries.

## Quality checks by layer

| Check | Expected outcome |
| --- | --- |
| Bronze fidelity | Both feeds reconcile to source counts and sample field values. Replaying unchanged inputs adds no rows. |
| Staging | Every exclusion is explainable. No silent rounding, overflow or loss of legitimate corrections. |
| Quote intervals | No negative lengths or overlapping states per ticker and date. Invalid updates stop prior coverage. |
| Matching | Matched plus unmatched equals comparison-eligible trades. No future matches, negative matched ages or multiplied trades. |
| Gold | Unique keys, valid coverage from 0% to 100%, and minute totals consistent with the daily population. |
| Publication | Both feeds and all outputs pass together. A failed revision leaves the previous successful version visible. |

## Rule references

Use the [NYSE calendar](https://www.nyse.com/markets/hours-calendars), [Massive correction glossary](https://massive.com/glossary/conditions-indicators), [trade eligibility guide](https://massive.com/blog/understanding-trade-eligibility) and [quote code guide](https://massive.com/knowledge-base/article/how-do-i-look-up-what-a-stock-quote-condition-code-means) when resolving the remaining decisions.

---

[← Business requirements](01_business_requirements.md) · [Processing SLA and data delivery →](03_processing_sla_and_data_delivery.md)
