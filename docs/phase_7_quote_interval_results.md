# Phase 7 · November 30 quote interval results

V1 serverless SDP, December 13 Central time. One normal update on revision `ab4d3cb`, selecting only `tick_data_lakehouse.sdp_silver.int_quote_intervals`. Update `d32dc6fa-0420-451d-8388-82a8cea56032`, REFRESH statement `01a27232-02b0-72c0-be35-2efe3e96023e`. See [readiness](phase_7_intermediate_readiness.md) and [acceptance criteria](project_specifications.md#phase-7--implement-silver-intermediate).

## Execution

| Measurement | Result |
| --- | ---: |
| Update (19:36:17.961–19:37:47.783 CST) | 89.822 s |
| Flow RUNNING to COMPLETED | 56.824 s |
| Refresh statement | 56.889 s |
| Regular updates read | 505,202,199 |
| Positive intervals written | 494,268,380 |
| Read bytes | 8,865,341,127 |
| Remote write bytes | 9,581,526,689 |
| Network bytes sent during shuffle | 19,963,346,227 |
| Local disk spill bytes | 729,037,174 |
| Aggregate task time | 1,196.937 s |
| Photon task time | 1,169.260 s |

[Query history metrics](https://docs.databricks.com/api/query-history/v1/query-history) cover only the refresh. Shuffle uses `network_sent_bytes`. This excludes local transfers and is distinct from shuffle reads. The early system history lookup returned no statement row. Task times overlap and are not billable units. The pipeline chose COMPLETE_RECOMPUTE for FIRST_COMPUTATION on an empty target despite the validation-only append forecast. No full refresh, retries, pipeline warnings or errors.

## Isolation and specification review

- Bronze trades and quotes retained their [accepted IDs](phase_3_bronze_acceptance.md), Delta version 2 and identical exposed Auto Loader file states. Both staging views retained their catalog IDs and update timestamps. Trades ID `944ec843-fe83-46e4-b227-defdc47a84bf`, quotes ID `42d48fee-a262-4146-82e0-85657a4e8a5a`. DESCRIBE HISTORY rejected the materialized views during preflight, so staging verification uses catalog metadata, events and refresh history instead of claiming underlying Delta version comparisons.
- Both Bronze and staging pairs and the trade matching view were explicitly EXCLUDED. The sole refresh targeted intervals. The pipeline returned to IDLE with only the two staging views and intervals in Silver. No source CSVs, new dates, tuning, trade matching or Gold work.
- Compared [the specification](project_specifications.md) with `70bf3c9`, before the accidental deletion. All 42 headings remained in order. Reviewed every changed line. Changes reflect status, approved session and matching rules, resolved Phase 6 questions and stricter Phase 7 checks. Dashboard metrics, Bronze rules, schemas, SLA, rollups, later phases and four benchmark configurations remain intact.

## Interval acceptance passed

One aggregate scan of the materialized intervals checked every row and ordered adjacent boundaries. A separate narrow staging scan grouped regular quotes by ticker and SIP nanosecond, independently selecting the maximum sequence and its eligibility. Per ticker, counts, invalid counts and sums of 64-bit xxHash fingerprints of (SIP ns, sequence, eligibility) matched. This is aggregate evidence with theoretical hash collision risk, not an exact payload join. Only grouped results returned locally.

- 9,965,772 ticker-times had multiple quotes, including 742 mixing valid and invalid updates. The 10,933,819 earlier sequences at tied instants had zero duration. The remaining 494,268,380 distinct ticker-times equal the materialized row count. No non-increasing effective sequences.
- 493,972,934 eligible and 295,446 invalid intervals. There were 113,522 valid-to-invalid transitions and 115,465 resumptions. No invalid interval carried a spread, midpoint or relative spread. No eligible calculation or side checks failed.
- Zero wrong dates, out-of-session boundaries, nonpositive durations, original/start differences, duration arithmetic failures, internal gaps, overlaps or incorrect final ends. Durations ranged from 39 to 23,399,987,770,529 ns.
- Reused Phase 6 ticker controls across both feeds. First and last update times matched for all 13,256 reporting symbols. BBAI.WS, BDMDW, BOW, DV and TOVX had no regular update and each contributes 23,400 seconds uncovered. Another 24 symbols had only invalid effective states. All 13,261 symbols balanced individually to 23,400,000,000,000 ns.

| State | Total ticker-nanoseconds | Scheduled time |
| --- | ---: | ---: |
| Valid | 305,708,538,409,552,528 | 98.5180% |
| Invalid | 4,323,239,962,412,200 | 1.3932% |
| Initial gap or no update | 275,621,628,035,272 | 0.0888% |
| Total | 310,307,400,000,000,000 | 100% |

## Projected one-second expansion

Summed `((quote_end_ns - 1) DIV 1000000000) - (quote_start_ns DIV 1000000000) + 1` over positive intervals, including invalid states. No expanded rows were created. These are projected logical memberships, not candidate trade pairs, actual shuffle rows or an estimate of runtime.

| Regular updates per ticker | Tickers | Intervals | Bin memberships | Factor |
| --- | ---: | ---: | ---: | ---: |
| None | 5 | 0 | 0 | — |
| 1–999 | 3,695 | 1,107,261 | 87,419,858 | 78.95× |
| 1,000–9,999 | 4,710 | 19,649,887 | 129,853,284 | 6.61× |
| 10,000–99,999 | 3,918 | 126,637,576 | 218,313,038 | 1.72× |
| 100,000–999,999 | 877 | 238,265,683 | 258,786,485 | 1.09× |
| ≥1,000,000 | 56 | 108,607,973 | 109,918,317 | 1.01× |
| **All** | **13,261** | **494,268,380** | **804,290,982** | **1.63×** |

The 401-symbol sample reproduced exactly 4,635,721 intervals, 3,496 invalid states, both duration totals and 13,899,568 memberships. The full-day projection is below the prior 815,509,599 bound. Preserve the sample's roughly 80× sparse expansion and the observed 78.95× full sparse factor for benchmarking. The 580,905 intervals exceeding 60 seconds account for 144,099,816 memberships (17.92%). Peak single-interval fanout is 23,400. Dense trade bursts remain a separate risk.

## Validation compute and review boundary

| Validation statement | Duration | Read bytes | Spill bytes | Task seconds |
| --- | ---: | ---: | ---: | ---: |
| Interval audit `b98594e6-1e79-45da-8633-49279b0ed883` | 51.598 s | 9,608,282,717 | 559,856,403 | 1,156.166 |
| Staging controls `0ad8751a-5882-48c1-840e-9fea8b68b439` | 13.262 s | 6,037,453,102 | 0 | 483.506 |

No usage rows had posted for the update at the first billing check (UTC usage date 2026-12-14, filter by update ID). DBUs and cost remain pending. Account for interactive validation separately. Connect sessions stopped. Only the interval portion of Phase 7 passed. Matching and the physical SDP range strategy remain untested on the full day and require separate approval.
