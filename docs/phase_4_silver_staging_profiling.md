# Phase 4 · Silver staging profile

**November 30, 2026 · Accepted.** Both accepted Bronze Delta tables were at version 2. The [Phase 3 controls](phase_3_bronze_acceptance.md) and [source exploration](nov30-exploration.md) remain the baseline. The decisions below were approved for [Phase 5](project_specifications.md#phase-5--implement-silver-staging). No Silver tables or pipeline changes were made.

## Decisions that affect the dashboard

Keep the regular-session dashboard on the agreed SIP report clock, **09:30 inclusive to 16:00 exclusive Eastern**. Count eligible opening and reopening trades inside that window. Show closing prints separately during reconciliation. Adding them to daily volume alone breaks the daily-to-minute rollup. Assigning them to 15:59 would misstate their report time.

Retain all 13,261 observed symbols, including 300 quote-only symbols. Label the population as the supplied US equities feed. No security master was used to distinguish common stocks from ETFs, warrants or other listings. Preserve all reported events, including excluded messages, in staging.

| Population | Rows | Interpretation |
| --- | ---: | --- |
| Raw trades | 130,005,065 | All sessions, including corrections and official prices |
| Regular-session trade reports | 121,569,800 | Before eligibility |
| Proposed activity | 121,524,427 | 15,551,964,899.435016 shares |
| Proposed comparison candidates | 112,823,561 | Before temporal matching |
| Raw quotes | 557,809,535 | All sessions |
| Regular-session quote updates | 505,202,199 | Before eligibility |
| Proposed regular-session usable updates | 504,904,757 | 493,903,153 normal and 11,001,604 locked |

The proposed populations are impact estimates from the observed aggregate groups. They assume the recommended rules below. Eligible quote update counts are not time-weighted coverage. Phase 6 still needs to resolve opening state, ordering ties, quote age and matching.

## Identifiers and duplicate evidence

Scope every key to the trading date, feed and approved source revision. Retain the revision as lineage across replacements.

| Candidate within that scope | Distinct values | Finding |
| --- | ---: | --- |
| Trade `id` alone | 44,104,929 | 1,854,586 values repeated. One appeared 73,724 times. |
| Trade `ticker, exchange, trf_id, id` | 130,003,580 | Recommended economic family key. Exactly 1,485 two-row families. |
| Same family plus `sip_timestamp` | 130,005,065 | Recommended trade report key. Every repeated family had two distinct SIP times. |
| Trade `ticker, sequence_number` | 130,003,580 | Reused by those same families. Add SIP time for a second report-level check. |
| Quote `ticker, sequence_number` | 557,809,535 | Recommended quote event key. No repeats. |

**Zero exact repeated source rows** in either feed. A complete duplicate must repeat its ticker and sequence. All repeated trade pairs differed in correction and SIP time, and no quote pair repeated. This establishes the result without hashing or shuffling every full row. Sequence numbers also round-tripped to text without changes. Recheck keys on each new date. A collision requires comparison of the original fields before classifying a redundant copy. Keep repeated prices and legitimate updates.

This agrees with Massive's [trade ID scope](https://massive.com/docs/rest/stocks/trades-quotes/trades) and [quote sequence definition](https://massive.com/docs/rest/stocks/trades-quotes/quotes). One day cannot establish a universal primary key.

## Correction rules

Reconcile the full source date before applying the session filter. A cancellation followed its original by as much as 5 hours 58 minutes 53 seconds. Only 276 cancellation messages were inside regular hours, compared with 1,434 canceled originals.

| Tape | 8 → 10 cancellation pairs | 1 → 12 correction pairs |
| --- | ---: | ---: |
| 1 | 514 | 1 |
| 2 | 380 | 5 |
| 3 | 575 | 10 |
| Total | 1,469 | 16 |

All 2,970 nonzero reports paired within tape and family, with the same sequence and increasing SIP time. A sequence 2518314 and AA sequence 2518334 were both 8 → 10. Neither contributes activity. All canceled pairs matched on price, size and conditions. Of the 16 corrected pairs, five differed in price, three in size and eleven in conditions. These categories overlap.

- A single code 0 is an ordinary candidate. For 8 → 10 and a documented 7 → 11 error pair, exclude both messages. No 7 → 11 pairs occurred.
- For a confirmed 1 → 12 pair retain code 1 as the corrected economic trade at its original report time, subject to activity rules. Code 12 carries earlier incorrect data. Never keep only the latest message. Omit corrected families from the contemporaneous comparison population to avoid hindsight.
- Preserve and flag missing counterparts, contradictory codes, ambiguous ordering or larger families. Exclude unresolved families from economic metrics until resolved. Massive labels the [correction glossary](https://massive.com/glossary/conditions-indicators) NYSE. The same patterns occurred on all three tapes. The treatment on other tapes remains a documented inference, especially for the 16 corrections.

## Trade conditions, auctions and activity

Parse integer lists after CSV decoding. Use separate condition and correction fields. For example, trade condition 8 is a closing print while correction 8 identifies a canceled original. There were 21 trade condition codes and 96 distinct raw combinations including null. Multiple codes occurred on 44,118,752 rows. Keep original arrays and use set membership for decisions. Any applicable exclusion wins. Null alone is neutral. Unknown or contradictory codes are unresolved and excluded from affected metrics.

| Observed condition codes | Recommended treatment |
| --- | --- |
| 15, 16, 38 | Official close, official open and corrected close messages. Exclude from all economic metrics, regardless of size. |
| 12, 13 | Extended-session reports. Exclude from regular metrics even if received inside regular hours. |
| 17, 18, 8 | Opening, reopening and closing prints. Apply code and report time together. Keep qualifying in-window activity and exclude from continuous comparisons. |
| 14, 37, 41 | Sweep, odd-lot and trade-through exemption modifiers. Permit activity and comparison when other checks pass. |
| 2, 7, 9, 10, 22, 29, 32, 35, 52, 53 | Permit otherwise eligible activity. Exclude from continuous comparisons as a conservative project policy covering special pricing, terms, crosses or reporting circumstances. |

Require a usable ticker and SIP time, positive price and size, a surviving reconciled trade and no confirmed redundant copy. Use one population for trade count, share volume, dollar volume and VWAP. Comparison additionally requires correction 0 and no conditions outside 14, 37 and 41, with absent conditions allowed. This is a project definition of a report-time comparison. It does not claim to replicate a vendor bar. See [Massive trade eligibility](https://massive.com/blog/understanding-trade-eligibility) and the [condition glossary](https://massive.com/glossary/conditions-indicators).

- All 24,018 nonpositive sizes were exactly zero, after the close, with correction 0. Of these, 5,147 had condition 38 and 18,871 had 38 plus 41. They are price messages. Flag the zero size and retain the row. No prices were nonpositive.
- Across all sessions, 103,537 official price messages carried 9,574,838,503 reported shares. Positive size alone would admit substantial non-trade activity.
- Of 121,569,800 regular reports, remove 1,721 nonsurviving correction messages or canceled originals, 27,974 official opens and 15,678 Form T reports. Those exclusions did not overlap on this date. There were 6,517,833 fractional sizes across all sessions.
- All 10,026 opening prints and 78 of 85 reopening prints fell inside regular hours. The remaining seven had condition 12. Code 9 alone cannot identify auctions. All 9,054 closing prints arrived after 16:00, from 0.000708202 to 268.361548739 seconds later. They represented 3,523,697,928 shares. Report this separately in reconciliation only. No additional dashboard metric or table is planned.

## Quotes

There were nine condition forms including null and ten indicator forms including null, with 40 observed combinations. Preserve the original update even if it terminates usable coverage. Do not carry a previous valid state through an invalid update.

1. Classify missing or nonpositive sides first (97,807 incomplete), then bid above ask (56,917 crossed), then equal positive sides (12,070,125 locked), otherwise normal (545,584,686). These are mutually exclusive full-day counts. Allow locked quotes at zero spread if other checks pass.
2. Permit condition 1, 1 with SIP-generated modifier 82, or absent conditions when the sides qualify. Exclude 2 and 2 with 82 (one-sided), 13 and 14 (opening and closing), 19 (closed) and 20 (non-firm) from continuous liquidity and matching. In regular hours 96,909 otherwise normal or locked rows had one-sided condition 2 with or without 82. Flag this disagreement instead of trusting displayed sides alone.
3. Under the [Massive LULD indicator definitions](https://massive.com/glossary/conditions-indicators), allow absent indicators or 1. Recommend retaining 5 and 6 as at-band observations with a flag (48 locked updates). Exclude 2, 3, 4, 7, 8 and 11 when either side is outside the band. Both occurrences of the list `11,3` therefore fail. Treat unfamiliar combinations as unresolved. Confirm field interpretation if the feed mapping differs. This screen is a policy for usable displayed liquidity, not a guarantee of execution.
4. Apply the same state screen to liquidity and trade matching. Keep extended-hours updates for boundary analysis and restrict measured time to the trading session. Quote sizes already represent [shares](https://massive.com/blog/change-stocks-quotes-round-lots-to-shares).

## Recommended staging types

| Fields | Type and observed evidence |
| --- | --- |
| Ticker, trade ID, source revision | STRING. Trade IDs were 1–14 characters. Preserve formatting. |
| Trading date, display time | DATE and TIMESTAMP. Derive display time from SIP time. Keep nanoseconds for ordering. |
| SIP, participant, TRF timestamps and sequence | BIGINT. Maximum sequence 14,251,723 trades and 281,608,136 quotes. Preserve raw zero TRF values but treat them as unavailable clocks. |
| Tape, correction, exchange IDs, TRF ID | INT. Tape 1–3, correction 0–12, trade exchange 1–23, quote exchanges 0–23, TRF ID 0–203. |
| Conditions and quote indicators | ARRAY&lt;INT&gt;. All observed tokens fit. Distinguish absent lists from unrecognized values. |
| Trade price and size | DECIMAL(18,6). Price 0.000200–873645.820000, size 0–123558610.000000. Smallest positive size 0.000001. |
| Bid and ask prices | DECIMAL(18,6). At most four decimals observed. Bid 0–872896.4000 and ask 0–962258.8600. |
| Bid and ask sizes | BIGINT. Maximum bid 1,721,800 and ask 3,629,000. Both round-tripped exactly. |
| Trade dollar value | DECIMAL(37,12). Maximum observed product 9,148,162,266.800000000000. Carry twelve decimal places through aggregation. |
| Status, session, reasons and flags | STRING classifications, ARRAY&lt;STRING&gt; reasons and BOOLEAN flags as specified. |

No tested numeric casts failed. Decimal comparisons against a wider representation found no loss. All 68,120,116 zero trade TRF timestamps coincided with TRF ID 0. The other 61,884,949 trade rows had nonzero TRF ID and timestamp. All quotes had zero TRF timestamp. These are distinct from nulls and are not reason enough to drop a row.

The raw product sum across groups was 1,964,188,788,450.607708012064 before exclusions. Even multiplying the observed maximum price and size and then multiplying by the full row count fits DECIMAL(38,12). The theoretical maximum values allowed by the column types do not guarantee safe totals for every future file. Retain overflow checks on new dates and validate division and weighted accumulators in their scheduled phases.

## Execution scope

Read only November 30 Bronze Delta. Reused prior null, session and sample evidence. Combined numeric and code profiling per feed (20.18 s trades, 29.48 s quotes), then used narrow exact sequence checks (7.13 s and 10.26 s), the family and ID check (10.10 s) and a filtered correction check (2.69 s). These are client-observed query durations, not DBUs or a pipeline benchmark. Databricks query history reported 26,849,650,547 bytes read across the six queries, 75.972 seconds of combined statement duration and zero bytes spilled to disk. This includes repeated reads of selected columns. No separate billing query was started solely for these interactive sessions. Only summaries returned locally. Both Spark sessions stopped. No original CSV scans, pipeline updates, extra dates or downstream writes.

## Review outcome

The owner approved the session, comparison, indicator, correction, type and candidate-key recommendations. Revalidate candidate keys when inputs change. Keep all securities and zero TRF values. Use collision checks instead of unconditional full-row deduplication. Cross-tape correction semantics remain an inference.

A lightweight [public reference check](https://massive.com/glossary/conditions-indicators) covered all 21 observed trade codes. The Update Volume column permits 18 and excludes 15, 16 and 38. The project further excludes closing and extended reports from standard activity. The owner accepted this reference for now. The separate [authenticated endpoint](https://massive.com/docs/rest/stocks/market-operations/condition-codes) requires REST credentials and its consolidated field was not independently retrieved.
