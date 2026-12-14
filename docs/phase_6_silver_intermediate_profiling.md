# Phase 6 · Silver intermediate profiling

**November 30, 2026 only · V1 · ready for review.** [Phase 5](phase_5_staging_results.md) is accepted. The [specification](project_specifications.md#phase-6--profile-for-silver-intermediate) calls for one shared interval history. A bounded left range join was feasible on the sample. Full-day scalability and the SDP physical plan still need verification. All decisions below are proposals.

## Session and opening state

Use the calendar's regular session, here 09:30 inclusive to 16:00 exclusive New York time, or [1796049000000000000, 1796072400000000000) in UTC Unix nanoseconds. Keep SIP times as BIGINT throughout. Never use rounded timestamps, participant time, TRF time or arrival order to break cross-feed ties.

Full-date per-ticker aggregates over the accepted staging views reconciled to 557,809,535 quotes and 130,005,065 trades. Within the session there were 505,202,199 quote updates (297,442 ineligible) and 121,569,800 trade reports, including 112,823,561 comparison candidates. Neither feed had a row exactly at either boundary.

- **Start uncovered.** All 13,261 symbols had pre-open quotes, but the last pre-open update was a median 14.84 seconds old at the bell and p95 was 2,409 seconds. It may reflect a different market. The first in-session update arrived a median 0.373 seconds after open among 13,256 reporting symbols (p95 1.827 s, p99 43.143 s). Five had none, 29 had no eligible update. Across all symbols, initial gaps total 275,621.628 ticker-seconds, 0.089% of scheduled time. This excludes subsequent invalid states.
- **Impact.** For 2,948 tickers a comparison candidate preceded the first regular update or there was no such update. One of these had no regular update. In the sample, 183 of 184 opening-gap trades had a pre-open state excluded only for session. Carrying it forward could increase matches but would change the regular-session definition. No backfill from a later quote.
- **Close and interruptions.** End the final state at close, even for inactive symbols. The median final stretch was 0.116 seconds, p99 about 19,005 seconds among reporting symbols. Preserve invalid states through the next update or close. Closed, non-firm, crossed, incomplete and other disallowed updates interrupt coverage under the staging rules. A new eligible state restores it. Silence alone does not establish a halt. No independent halt feed was checked, so continuous validity during silent halts cannot be certified. Do not infer a restart from a trade or carry state overnight.

## Sample and ordering evidence

For timing, use whole symbol histories to avoid truncation at sample edges. Stratify by count of regular quote updates. Sort tickers, then sample without replacement with Python Random(6) in alphabetical band-name order, including all zero-update symbols. The busiest band contains only GOOGL in this sample. Five additional high-pair-count symbols were checked separately for density. These are diagnostics, not market estimates.

| Band | Regular updates | Selected / available | Matched | Invalid | No state | Ambiguous | Matched age >60 s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| none | 0 | 5 / 5 | 0 | 0 | 1 | 0 | 0 |
| sparse | 1–999 | 240 / 3,695 | 66,456 | 750 | 147 | 8 | 29,256 |
| mid | 1,000–9,999 | 120 / 4,710 | 297,362 | 301 | 27 | 15 | 27,893 |
| active | 10,000–99,999 | 30 / 3,918 | 514,276 | 424 | 9 | 13 | 907 |
| busy | 100,000–999,999 | 5 / 877 | 96,185 | 17 | 0 | 3 | 19 |
| peak | ≥1,000,000 | 1 / 56 | 890,284 | 1,035 | 0 | 32 | 0 |
| **Total** | | **401 / 13,261** | **1,864,563** | **2,527** | **184** | **71** | **58,075** |

- **Quotes at one SIP nanosecond.** Of 4,712,620 regular updates, 72,466 ticker-time groups had multiple quotes (up to six). Eleven groups mixed eligible and invalid states. [Massive](https://massive.com/docs/rest/stocks/trades-quotes/quotes) defines increasing per-symbol quote sequence. [Phase 4](phase_4_silver_staging_profiling.md) verified uniqueness. No sequence reversals appeared in sampled quotes ordered by SIP then sequence through the close. Use the highest sequence at a tied instant for subsequent state. Retain all staging rows. Compute the next SIP time in this order before removing the 76,899 zero-duration predecessors. Do not choose a valid quote preferentially. If sequencing is unresolved, block that state until the next unambiguous update and investigate before acceptance.
- **Trade ties.** Keep all 41,274 extra candidate trades at repeated ticker-times. No evidence establishes shared ordering across feeds. Mark all 71 exact trade–quote ties ambiguous, even if the quote is invalid. Never fall back to the previous quote. Another 27,804 matches and 60 invalid-state cases shared a displayed microsecond but differed in nanoseconds.
- **Clocks.** Full-date SIP minus participant time was negative for 5,030 eligible updates and 2,541 comparison candidates. For sampled peak-band midday valid intervals the median difference was 14,837 ns, versus 349,648 ns for matched trades (p99 353,049 and 522,412,634 ns respectively). These clocks cannot substitute for SIP report time.

## Duration and age

The sample had 4,632,225 valid and 3,496 invalid positive intervals. There were 1,437 valid-to-invalid transitions into positive invalid intervals in raw sequence order. Zero-duration transitions can change the effective transition count. Valid, invalid and uncovered time totaled 9,063,123.912, 200,969.125 and 119,306.964 ticker-seconds respectively (rounded). Valid coverage was **96.59%** of 9,383,400 scheduled ticker-seconds. Filtering invalid quotes first would allow stale fallback for trades and overstate liquidity.

Matched age ranged from 1 ns to 22,102.749 seconds. **Keep age without a cutoff.** The sample match rate was 99.851% of 1,867,345 candidates. Rejecting ages above 60 seconds would lower it to 96.741%, and above one second to 80.306%. Long ages concentrate in quiet symbols. Age measures time since the last update, without proving continued executability.

Approximate p50 / p90 / p95 / p99 in **milliseconds**, computed at accuracy 10,000 from integer nanoseconds. Interval observations are grouped by start, trades by report time. Open means 09:30–10:00, mid 10:00–15:30, close 15:30–16:00 ET. No clipping at these diagnostic boundaries.

| Activity | Time | Valid interval duration | Matched quote age |
| --- | --- | --- | --- |
| sparse | open | 45.117 / 56539.683 / 189765.207 / 1406178.897 | 18284.26 / 315134.379 / 524860.397 / 1098798.302 |
| sparse | mid | 100.1 / 150000.689 / 373213.832 / 1508634.641 | 63618.607 / 995994.674 / 1781857.782 / 4870231.701 |
| sparse | close | 13.701 / 29805.502 / 79026.62 / 297869.627 | 4657.416 / 211811.021 / 512635.928 / 2681410.867 |
| mid | open | 17.777 / 4985.504 / 11284.505 / 44004.503 | 968.159 / 41541.509 / 78089.449 / 242820.122 |
| mid | mid | 24.538 / 14244.226 / 31667.977 / 112403.777 | 3382.287 / 72733.948 / 132947.121 / 355551.817 |
| mid | close | 6.671 / 5441.427 / 12874.576 / 48435.697 | 236.775 / 15527.211 / 29943.833 / 89901.862 |
| active | open | 0.652 / 533.007 / 1463.224 / 6060.763 | 43.791 / 4088.516 / 7637.671 / 26131.229 |
| active | mid | 1.333 / 1234.899 / 3000.409 / 11051.244 | 146.483 / 5748.418 / 10557.077 / 31002.154 |
| active | close | 0.652 / 572.831 / 1395.428 / 5611.996 | 7.241 / 1639.269 / 3314.39 / 10544.283 |
| busy | open | 0.566 / 100.073 / 211.681 / 875.875 | 10.106 / 1187.607 / 2460.137 / 5882.783 |
| busy | mid | 0.366 / 127.815 / 323.182 / 1569.586 | 11.49 / 1890.705 / 3516.226 / 10607.616 |
| busy | close | 0.251 / 85.073 / 212.984 / 1113.079 | 1.544 / 572.919 / 1225.468 / 3863.007 |
| peak | open | 0.3 / 35.832 / 85.382 / 291.031 | 7.404 / 189.098 / 298.775 / 596.597 |
| peak | mid | 0.328 / 41.407 / 92.598 / 344.167 | 6.152 / 196.084 / 334.709 / 723.999 |
| peak | close | 0.142 / 21.976 / 46.2 / 194.601 | 0.246 / 45.428 / 105.065 / 346.14 |

## Join feasibility

1. Compute one state history per date and ticker as above, including invalid states. Join candidates on date, ticker and start ≤ report < end. Test equality to the original quote timestamp before accepting a match. Keep source identifiers and age for diagnostic purposes where a state exists. Leave unmatched price measures and classes null.
2. The unhinted initial EXPLAIN showed a shuffled hash join keyed on date and ticker with residual inequalities. Summing regular quote counts × comparison counts by ticker gives **60,508,213,101,306** raw possible pairs before time filtering or collapsing ties. This is exposure, not observed output. SOXL alone accounts for 7.21 trillion. Avoid any all-prior-quotes join.
3. A [range join](https://docs.databricks.com/aws/en/optimizations/range-join) with the trade on the left and a one-second bin (1,000,000,000 BIGINT units) added bin keys and a point-in-range predicate to the initial plan. Bins restrict candidates while exact nanoseconds decide membership. For nonoverlapping intervals, each second contains at most its distinct starts plus one carried state. Even counting empty-trade seconds, interval-bin memberships are bounded by 505,202,199 + 13,261 × 23,400 = 815,509,599 for this date. Do not persist expanded rows.
4. Summing trades × (distinct starts + 1) per ticker-second bounded sample candidate comparisons at 128,261,635. The separate SOXL, NVDA, QQQ, SNDK and ANT check bounded 8,176,053 trades at 2,203,145,108 comparisons combined. ANT reached 35,208,360 possible comparisons in one second. SOXL had 259,142 tied quote groups, nine with conflicting eligibility. These bounds describe possible work, not allocated memory or elapsed time.
5. The bounded range probe and an independently ordered combined stream agreed on all four status counts and on minimum, maximum and summed age per state-bearing status. Zero interval predicate violations. This is aggregate agreement, not row-by-row proof. Prefer the shared intervals and explicit range join if the SDP plan retains the bin keys. If it loses them or density is prohibitive, stop before full execution and assess a sorted stream of interval starts and trades carrying the latest state, including invalid updates. That approach avoids pair generation but requires ordering the combined input.

## Phase 7 acceptance proposal

- Verify approved staging revisions and recheck ordering assumptions. Test the open and exact close, no update, long silence, an invalid final state, conflicting simultaneous quotes, equal-time trades, a one-nanosecond gap, locked prices and a halt-like interruption on fixtures. Check a dense symbol and a sparse symbol against an independent ordered reference by trade key.
- Require one positive interval per distinct in-session ticker and SIP instant with resolved sequence. Verify original timestamps, adjacency through close, no overlap, no pre-open leakage and no eligibility across invalid states. For every ticker reconcile initial uncovered + valid + invalid duration to 23,400,000,000,000 ns, including symbols with no updates. Reproduce the specification's 50% coverage example.
- Require **112,823,561** unique candidate report keys and rows for this snapshot, no missing or extra keys, matched + no state + invalid + ambiguous = total. Reconcile ties and status counts independently. Each match uses the latest eligible prevailing state, strictly earlier than the report with positive exact age and exclusive end. No future state, backward fallback or arbitrary expiry. Each match has exactly one price class and spread bucket. Check decimal midpoint, spread, deviations and locked classification against the specification. Unmatched rows contribute no comparison measures.
- Inspect the planned and actual join, row expansion, refresh strategy, timing, reads, writes, spill and billing. Seek approval before full-day work or unexpected reprocessing. Preserve [Phase 5 performance evidence](phase_5_staging_results.md#execution) for later benchmarking, including 33,934,381,194 quote spill bytes, 260,010,130 trade input rows, 4,262.516 aggregate task-seconds and both first-build complete recomputations versus the append-only dry run. No tuning applied.

## Compute scope

Five data statements on serverless Connect, using only staging Delta and returning aggregates. Query history reported 35,893,746,408 bytes read across the statements, 35.985 seconds summed statement duration including associated planning entries and zero disk spill. Symbol sampling limited sorting and joining, but column reads still spanned many files. No DBU or invoice amount inferred from duration. Sessions stopped. No pipeline updates, additional dates, source reads, persistent outputs or full-day temporal join.

| Check | Statement ID |
| --- | --- |
| Quote controls | 3e3c8b95-fa6d-479c-9b65-3c99e021fcf2 |
| Trade controls | 0933748b-c44b-4f7f-a0a3-2ae61821562f |
| Ordered sample | 7a588377-2c23-46d9-903e-10c3de67bafa |
| Density | 614da9ef-24f8-4562-88b9-306782aacdb4 |
| Range probe | b65cd6bc-20a6-4264-bc2e-1ca0fdae9881 |
