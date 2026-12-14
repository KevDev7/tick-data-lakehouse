# Phase 7B · November 30 trade–quote matching

**Phase 7 acceptance checks passed for November 30, 2026.** One normal V1 serverless SDP update at revision `1e89b6f`, selecting only `tick_data_lakehouse.sdp_silver.int_trades_with_quotes`. [Phase 7A](phase_7_quote_interval_results.md) established interval correctness and full-session coverage. [Readiness tests](phase_7_intermediate_readiness.md) cover boundary and tie fixtures, the 50% coverage example and decimal edge cases. This completes the [Phase 7 checks](project_specifications.md#phase-7--implement-silver-intermediate) for review.

## Reconciliation

| Outcome | Rows |
| --- | ---: |
| Matched | 112,641,565 |
| Invalid prevailing state | 172,185 |
| No preceding regular state | 5,543 |
| Ambiguous cross-feed ordering | 4,268 |
| **All comparison candidates** | **112,823,561** |

The match rate was **99.8387%**. All 181,996 unmatched trades remain in the output. A full comparison grouped both sides by date, ticker, exchange, TRF ID, trade ID and SIP nanoseconds. Each key appeared once in staging's comparison population and once in the output. No missing, extra, repeated or wrong-date keys. No changes to sequence, price or size.

- **Time and state.** Full-output checks found zero future quotes, negative ages, status inconsistencies or session violations. Matched age spanned 1 to 23,393,366,373,985 ns. Exact ties remained unmatched at age zero. No age limit was applied.
- **Independent reference.** On all 1,867,345 candidate rows in the [401-symbol sample](phase_6_silver_intermediate_profiling.md), including dense and sparse histories, independently ordered the original staging quote updates and candidate reports by ticker, SIP nanoseconds, event kind and sequence. Carried every state, including invalid updates. Compared status, quote SIP time, sequence and age per trade. Zero discrepancies. All four counts and age totals and extrema reproduced Phase 6. This independent timeline check was sampled. A second full-day temporal join was unnecessary given the verified interval history, executed predicates and full key reconciliation.
- **Price measures.** Recomputed class, spread bucket, spread, midpoint and absolute deviation on the full output. Decimal identities checked exactly, normalized measures within 0.00000001 bp. No failures. No unmatched trade carried a quote-dependent price measure, size, class or range.

| Price class | Matched trades | Provisional spread band (bp) | Matched trades |
| --- | ---: | --- | ---: |
| Inside spread | 65,723,752 | [0, 2) | 24,635,747 |
| At bid | 20,616,399 | [2, 5) | 27,930,783 |
| At ask | 19,849,993 | [5, 10) | 21,067,623 |
| Outside spread | 4,140,101 | [10, 20) | 16,744,276 |
| At locked price | 2,311,320 | ≥20 | 22,263,136 |
| **Total** | **112,641,565** | **Total** | **112,641,565** |

These are two independent distributions. Outside-spread reports alone do not establish errors or execution quality.

## Physical plan and measured expansion

Before execution, Connect EXPLAIN read the two materialized inputs and showed a binned Photon left outer join on ticker, date and point/interval bin. No unbounded ticker-date pairing. Column statistics were incomplete. No statistics or tuning changes were made.

The [completed SDP query profile](https://dbc-db4387fa-f176.cloud.databricks.com/sql/history?o=7474648563362691&queryId=01a27237-305c-7a9e-a233-638d59a5ee66&queryStartTimeMs=1797212550770) confirmed execution 2, operator 4, Photon Shuffled Hash, Left Outer. The running display initially said Build Right. The completed profile showed **Build Left**, as in preflight. Keys were pointBinId/binId, ticker and trading_date. The pointinrange predicate retained BIGINT start ≤ trade < end with 1,000,000,000 ns bins. It joined all states before eligibility checks.

- The quote scan fed 494,268,380 intervals into Generate. The operator and quote shuffle each displayed **804.30 million** rows, about **1.63×**. The final join returned 112,823,561 rows, one per candidate. Its 917,127,799 hash lookups are a separate metric.
- Phase 7A counted 804,290,982 logical half-open memberships. The physical generator used the end bin in the plan. One extra boundary bin per 13,256 closing intervals would give 804,304,238, consistent with the rounded display. This explanation is an inference. The UI did not expose the exact generated count. The exclusive end predicate still governs matches.
- Preserve the **78.95×** sparse-ticker projection and **144,099,816** logical memberships from 580,905 intervals over 60 seconds. The profile attributed spill to the quote-side shuffle, with zero left/right join-operator spill. The profile does not isolate spill by symbol or duration. No tuning or alternative full-scale join was run.

## Execution and cost

Update `4b4d063a-a145-43ae-9690-3028f85cd554` ran December 13 from 19:41:53.194 to 19:45:40.587 CST. REFRESH statement `01a27237-305c-7a9e-a233-638d59a5ee66`. COMPLETE_RECOMPUTE due to FIRST_COMPUTATION on the empty target. No full refresh, warnings, failures or retries.

| Refresh measurement | Value |
| --- | ---: |
| Update elapsed | 227.393 s |
| Flow RUNNING to COMPLETED | 189.542 s |
| Statement duration | 189.765 s |
| Input rows | 607,091,941 |
| Bytes read | 10,285,146,371 |
| Remote bytes written | 5,627,973,538 |
| Network shuffle bytes sent | 26,167,504,037 |
| Local disk spill bytes | 4,738,877,691 |
| Aggregate task time | 2,722.348 s |
| Photon task time | 2,694.012 s |

Network shuffle excludes local transfers. Task times overlap. Neither task time nor elapsed time represents DBUs. Billing returned no usage rows for either Phase 7 update at the initial check on UTC usage date 2026-12-14. DBUs and USD remain pending. Interactive checks are separate.

| Validation statement | Duration | Bytes read | Task seconds |
| --- | ---: | ---: | ---: |
| Output measures `bd68b61f-7c59-4bea-a50a-43b1d3262fff` | 14.520 s | 3,880,176,053 | 95.875 |
| Report keys `df540e5e-1300-4bf5-9d43-36afc0b2bf68` | 22.741 s | 7,956,572,439 | 457.996 |
| Sample reference `9b97824b-435c-455a-85dd-2b55b2c25eb3` | 10.207 s | 11,381,191,166 | 125.071 |

All three validations reported zero spill. Only aggregates returned locally. Spark sessions stopped.

## Upstream isolation

Both Bronze flows, both staging views and the interval view were explicitly EXCLUDED. Before and after, Bronze IDs and Delta versions (2) matched, exposed Auto Loader file states matched, and all five upstream catalog IDs and update times were unchanged. Interval view ID `291caf0c-85e5-46be-b797-fbcde3fa8218`. The other four inputs matched Phase 7A. Staging and interval isolation is based on catalog metadata, refresh history and events, without direct access to underlying materialized view Delta history. Pipeline returned to IDLE. No additional dates or Gold work.
