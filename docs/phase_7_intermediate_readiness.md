# Phase 7 · Silver intermediate readiness

**Development checks passed. Full-day execution and acceptance are pending.** V1 serverless SDP, code `75ae7f6`, November 30 only. See the [approved requirements](project_specifications.md#phase-7--implement-silver-intermediate), [Phase 6 evidence](phase_6_silver_intermediate_profiling.md) and [Phase 5 performance baseline](phase_5_staging_results.md).

## Implementation

[Definitions](../pipelines/silver/definitions.py) register two materialized views in `tick_data_lakehouse.sdp_silver` on the existing pipeline. The [transformations](../pipelines/silver/intermediate.py) use the November 30 calendar entry and audited staging sequences. Revalidate revisions, sequence uniqueness and ordering before accepting changed inputs.

- `int_quote_intervals` (16 columns) reads `stg_quotes`. Order every regular update by SIP nanoseconds and quote sequence within ticker and date. Take the next time before removing zero durations. This leaves the highest sequence at tied instants. Preserve invalid states, end the final state at close and leave the opening gap uncovered. A symbol without a regular update has no interval rows. Start coverage checks with the union of staging symbols so these symbols retain a full uncovered session.
- `int_trades_with_quotes` (25 columns) reads `stg_trades` and the shared interval view. Use a left [range join](https://docs.databricks.com/aws/en/optimizations/range-join) on ticker, date and BIGINT start ≤ report < end. The bin is 1,000,000,000 ns. Preserve the candidate report key and use `no_preceding_state`, `ambiguous_ordering`, `invalid_state` or `matched`. Keep available quote sequence, original timestamp and uncapped age even for blocked states. An exact tie has age zero and takes precedence over invalidity. Only matches get prices, sizes, metrics, classes and provisional spread buckets. Decimal cross-products determine bucket membership before floating-point display.
- Future PySpark alternative: merge interval starts and eligible trades per ticker and date in SIP order. At equal times process the final quote state first solely to detect ties. Carry the entire latest state, including invalidations, and emit one result per trade. Clear it at the session boundary. This avoids range candidate expansion but requires sorting the combined events. Phase 6 found equal aggregate results on 401 symbols. The fixture uses an independent ordered reference. No second production join was added.

## Verification

- [Synthetic fixtures](../tests/intermediate_fixtures.py) ran via `.venv-tick-connect/bin/python -Bu tests/intermediate_fixtures.py`. All 10 symbols, 111 intervals and 119 candidate trades passed. The ordered reference agreed by synthetic trade ID on status, sequence and age. Checks include a dense sequence crossing a bin boundary, sparse and trade-only symbols, pre-market-only and quote-only cases, exact open and close, a one-nanosecond interval, simultaneous updates with conflicting eligibility, invalidation and recovery, old quotes, all five price classes, half-microdollar midpoint precision and exact bucket edges. The 60-second example produced 30 valid seconds and a spread numerator of 1 USD-second. The two collection statements reported 1.055 s combined, zero input bytes and zero disk spill. Spark sessions stopped.
- Serverless Connect EXPLAIN over the staging relations with the interval definition inlined showed a Photon left outer join on `pointBinId`, `binId`, ticker and date, with `pointinrange`, the exact half-open predicates and `1.0E9`. No real rows were collected. This checks the PySpark plan outside SDP.
- Existing pipeline validation-only update `d49d5be8-cd1d-45fa-9324-d517a71d01e6` completed in 41.312 s. Both dependencies and output schemas matched, including BIGINT times and DECIMAL(20,7) price measures. Both dry-run maintenance choices were append-only. The validation log exposed only the outer projection in `flow_definition.explain_text`. **The actual SDP physical join and refresh strategies remain unverified.** No REFRESH statement was executed, no intermediate objects appeared and the pipeline returned to IDLE. These timings do not establish DBUs or charges.

## Expansion risk from existing Phase 6 summaries

For positive intervals count elapsed second bins as `((end_ns - 1) DIV 1000000000) - (start_ns DIV 1000000000) + 1`. The exclusive end prevents an extra membership on exact boundaries. These are logical memberships, not measured shuffle rows, memory or output.

| Sample activity | Positive intervals | Longer than 60 s | One-second memberships |
| --- | ---: | ---: | ---: |
| Sparse | 71,339 | 9,399 | 5,685,153 |
| Mid | 494,257 | 9,327 | 3,301,929 |
| Active | 1,256,385 | 443 | 1,958,352 |
| Busy | 1,522,825 | 6 | 1,639,820 |
| Peak | 1,290,915 | 0 | 1,314,314 |
| **Total** | **4,635,721** | **19,175** | **13,899,568** |

Sparse symbols expanded about 80× versus 3× overall. A single full-session state can touch 23,400 seconds. Across all symbols Phase 6 bounded memberships at 815,509,599. The five separately checked high-activity symbols had up to 2.20 billion candidate comparisons combined. Long intervals drive replication while bursts drive comparisons. Neither changes the required single output per trade. No new market-data scan, expanded table or optimization experiment was needed.

## Before full execution

1. Obtain approval. Reconfirm accepted staging inputs and pipeline revision. Prefer an intervals-only normal update first, with upstream flows excluded. Reconcile all 13,261 symbols, including the five with no regular update and 29 with no eligible update. Check adjacency and exact session duration. Compare observed expansion with the Phase 6 bounds.
2. With the materialized intervals available, EXPLAIN the matching definition against the actual two views before a separately selected matching update. Require binned range keys and exact predicates. Inspect the [SDP REFRESH query profile](https://docs.databricks.com/aws/en/ldp/query-history) during execution for the actual strategy. Stop on an unbinned ticker/date join, unexpected upstream work or excessive expansion. Do not retry expensive work without approval.
3. Apply all Phase 7 acceptance checks, including 112,823,561 candidate keys, independent dense and sparse key comparisons, status reconciliation, measure and age checks, timing, spill, refresh and billing. Stop for review before Gold.
