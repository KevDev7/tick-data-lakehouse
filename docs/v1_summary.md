# V1 · Accepted serverless reference

**Closed December 13, 2026.** The four sessions from November 30 through December 3 passed the [business and output requirements](project_specifications.md) tested in V1. The implementation uses two Bronze streaming tables, four Silver materialized views and four Gold materialized views. The [three-page dashboard](../dashboards/market_review.json) remains an unpublished draft. Its Gold refresh timestamp is maintained manually.

Five source pairs are stored in S3. The [manifest](../sdp/bronze/source_manifest.py) admits four. December 4 and controlled source replacement testing are deferred. SDP orchestration is out of scope. No scheduled delivery, automated recovery, publication guarantee or live SLA compliance was established. The final update ran at revision `a8d4024`. The dashboard definition and version 5 Bronze snapshot references were saved at `a0b5393`.

## What V2 should reproduce

Use the same revisions, session boundaries, business populations, ten table grains and output definitions. The [December 3 report](phase_9c_december_3_results.md) lists all ten four-day row counts. Compare per-date and per-ticker results before measuring performance. Counts alone cannot detect changes in eligibility or weighting.

| Session | Trade rows | Quote rows | Tickers in Gold | Minute rows | Comparison candidates | Matched |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [Nov 30](phase_8_gold_results.md) | 130,005,065 | 557,809,535 | 13,261 | 5,171,790 | 112,823,561 | 112,641,565 |
| [Dec 1](phase_9b_results.md) | 131,978,936 | 503,596,579 | 13,263 | 5,172,570 | 114,110,510 | 113,974,035 |
| [Dec 2](phase_9c_december_2_results.md) | 120,591,250 | 470,793,211 | 13,274 | 5,176,860 | 104,323,961 | 104,188,938 |
| [Dec 3](phase_9c_december_3_results.md) | 133,168,187 | 589,245,184 | 13,271 | 5,175,690 | 113,273,200 | 113,084,970 |
| **Total** | **515,743,438** | **2,121,444,509** | **53,069 ticker-days** | **20,696,910** | **444,531,232** | **443,889,508** |

- **Use corrected December 1 activity.** The [December 2 correction](phase_9c_december_2_results.md#condition-correction) supersedes the original STNE totals. Code 27 adds two trades, 96,540 shares and $796,455 to eligible activity, with no comparison change. December 1 has 122,727,770 eligible activity trades. Trade code 31 stays flagged and excluded.
- **Preserve state changes.** A trade must have a strictly earlier usable quote at SIP report time. Exact ties remain ambiguous. Invalid updates interrupt coverage. Quote indicator 12 remains unknown. Three December 3 updates contained it alongside 2 or 4 and stayed excluded. Two GCO updates shared a timestamp, so only the last sequence had duration. Do not carry premarket quotes into the session or impose an age cutoff.
- **Preserve units and missing values.** Compare exact decimal amounts and nanosecond boundaries, including the seven ZNB trades exactly at 20 bp. For floating-point controls use the recorded 1e-9 relative or 1e-10 absolute tolerance. Verify all 390 minutes per ticker, the first four null rolling volumes, volatility requiring 16 consecutive positive VWAPs, and null changes without a valid predecessor. The consecutive full-session sample does not exercise holidays, early closes or daylight saving transitions.

## What the runs established

November 30 was built and checked in stages. Its timings cannot be summed into a comparable single update. The next three runs each admitted one new source pair. Historical Bronze flows wrote zero additional bytes. SDP recomputed every Silver and Gold view over all admitted dates each time.

| New session | Days | Elapsed | Read GB | Remote write GB | Shuffle GB | Spill GB | Task hours | Views reporting changed fingerprints |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Dec 1 | 2 | 20m 40s | 136.22 | 89.85 | 253.13 | 95.62 | 6.07 | 8 of 8 |
| Dec 2 | 3 | 20m 19s | 218.21 | 129.19 | 592.19 | 16.62 | 10.20 | 5 of 8 |
| Dec 3 | 4 | 25m 42s | 260.90 | 175.54 | 826.58 | 121.26 | 14.45 | 0 of 8 |

Only the December 3 run kept all downstream code unchanged. Five views reported cost-model rejection of incremental maintenance. Intraday, daily market and daily trade–quote views reported floating-point nondeterminism. These diagnostics explain the selected strategies for this sample. They do not rank classic versus serverless performance.

The table uses decimal GB and aggregate task time across workers. Pipeline time excludes interactive checks and dashboard delivery. The provisional 60-minute processing target and noon Eastern deadline remain separate requirements. Preserve these observations for later Spark UI analysis:

- [Source parsing](phase_1_pre_bronze_validation.md) and [Bronze execution](phase_2_bronze_results.md) isolate the single gzip stream per feed. [Unchanged Bronze replay](phase_3_bronze_acceptance.md) added zero rows on November 30. No broader replacement or recovery claim follows.
- [Staging profiling](phase_4_silver_staging_profiling.md) and [staging execution](phase_5_staging_results.md) document correction families, repeated trade scans and 33.93 GB of quote spill on November 30.
- [Temporal profiling](phase_6_silver_intermediate_profiling.md), [interval results](phase_7_quote_interval_results.md) and [matching results](phase_7_trade_quote_results.md) preserve the one-second range join, long-interval expansion, sparse-ticker evidence and ordered-event alternative.
- [Gold readiness](phase_8_gold_readiness.md), [Gold reconciliation](phase_8_gold_results.md) and [dashboard checks](phase_9a_dashboard.md) document decimal precision, rolling windows, refresh diagnostics and null presentation. December 3 dashboard validation covered SQL and definition readback. The last browser check covered November 30 and December 1.

## Billing reconciliation

No usage rows had posted at the recorded checks. All nine updates ran on December 14 UTC in workspace `7474648563362691`. Use the [billing query pattern](phase_3_bronze_acceptance.md) with the update IDs below. Sum net usage including corrections, verify pricing coverage and label list-price estimates separately from actual charges. Keep exploration, interactive validation, dashboard compute and AWS expenses separate. A pipeline subtotal cannot establish total project spend.

| Update | Update ID | Net DBUs | List USD | Billed USD |
| --- | --- | ---: | ---: | ---: |
| Bronze | `436e2a4a-54a5-4d29-a418-edfa9121602c` | Pending | Pending | Pending |
| Bronze replay | `6646155c-0477-4daf-9492-a5915a9ad531` | Pending | Pending | Pending |
| Staging | `aedc2601-d839-402c-a30b-36fddaea27a4` | Pending | Pending | Pending |
| Intervals | `d32dc6fa-0420-451d-8388-82a8cea56032` | Pending | Pending | Pending |
| Matching | `4b4d063a-a145-43ae-9690-3028f85cd554` | Pending | Pending | Pending |
| Gold | `9e36d9a2-e51a-4206-8203-d95a5748aeb1` | Pending | Pending | Pending |
| December 1 | `37038b79-f2bc-4264-841d-3067ec126b3e` | Pending | Pending | Pending |
| December 2 | `8159fedb-321a-46e4-a396-d6f1ba0c878a` | Pending | Pending | Pending |
| December 3 | `e81e0534-dc27-4c6d-adfe-e1d6490e65aa` | Pending | Pending | Pending |

## Handoff to V2

The owner will write and run traditional PySpark notebooks on classic Databricks compute with step-by-step guidance. Start with one session when ready. Check business equivalence before interpreting Spark plans, stages, task distribution, shuffle, spill and cost. Keep V2 as the baseline. Evaluate measured manual changes in V3, automatic optimization in V4 and their combination in V5. Use saved V1 evidence without further paid V1 runs.
