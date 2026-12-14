# Phase 5 · November 30 Silver staging execution

**V1 · December 13, 2026 · Serverless SDP with Photon.** One normal update of [the existing pipeline](https://dbc-db4387fa-f176.cloud.databricks.com/pipelines/792fdda7-8282-48d6-a537-1d48f9e55392) at code revision `c6f7991`. Only `tick_data_lakehouse.sdp_silver.stg_trades` and `tick_data_lakehouse.sdp_silver.stg_quotes` were selected. Update ID `aedc2601-d839-402c-a30b-36fddaea27a4`. No full refresh, checkpoint reset, retry, additional date or Phase 6 work.

## Execution

The update ran from 19:11:09.102 to 19:15:03.419 Central, **234.317 seconds** including startup and planning. The two flow durations overlap and run from each RUNNING event to COMPLETED. Both finished successfully. No warnings or errors were reported. The pipeline returned to IDLE.

| View | Flow duration | Output rows | Bytes read | Remote write bytes | Local spill bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Trades | 193.515 s | 130,005,065 | 11,096,014,311 | 6,037,427,065 | 641,712,066 |
| Quotes | 180.794 s | 557,809,535 | 14,235,056,754 | 16,307,409,110 | 33,934,381,194 |
| Total | | 687,814,600 | 25,331,071,065 | 22,344,836,175 | 34,576,093,260 |

Databricks reported `COMPLETE_RECOMPUTE` with reason `FIRST_COMPUTATION` on both views. This was the initial materialization from accepted Bronze Delta. The append-only choice in the [dry run](phase_5_staging_readiness.md) does not establish how a future refresh will behave.

Refresh statement metrics include repeated input reads. Trade reconciliation and the detail projection together read 260,010,130 input rows, twice the trade population. The output preserved each report once. Quote spill was the main temporary I/O observation. Spill is separate from persistent writes. These readings exclude the later validation queries.

## Bronze isolation

The [preflight](../scripts/check_silver_inputs.py) passed immediately before and after the update. Both table IDs and Delta versions matched the [accepted snapshots](phase_3_bronze_acceptance.md). The event log explicitly marked both Bronze flows EXCLUDED. Neither was started.

| Bronze flow | Table ID | Delta version | Auto Loader file size |
| --- | --- | --- | ---: |
| trades_20261130 | `dec6aa6a-c707-49db-bdf6-3ee5ec402d57` | 2 → 2 | 3,133,056,714 |
| quotes_20261130 | `59a290ab-5399-4d07-a9f2-31307334d245` | 2 → 2 | 9,966,801,438 |

The [Auto Loader file state](https://docs.databricks.com/aws/en/sql/language-manual/functions/cloud_files_state) returned the same single November 30 file per feed. All returned fields matched before and after, including path, size, creation and discovery times, flow and source ID. Processing and commit times were null both times. This checks exposed checkpoint state, not a byte-level comparison of managed checkpoint internals.

## Acceptance results

**All projected counts matched.** One aggregate query per Silver view checked [Phase 5 criteria](project_specifications.md#phase-5--implement-silver-staging) against saved [Phase 4](phase_4_silver_staging_profiling.md) controls. There was no repeat Bronze or CSV scan for validation. Only grouped results were returned. The checks ran in 47.79 s and 34.37 s respectively and read 21,937,294,673 bytes in total.

| Population | Projected | Observed | Difference |
| --- | ---: | ---: | ---: |
| All trade reports | 130,005,065 | 130,005,065 | 0 |
| Volume-eligible trades | 121,524,427 | 121,524,427 | 0 |
| Trade-quote comparison candidates | 112,823,561 | 112,823,561 | 0 |
| All quote updates | 557,809,535 | 557,809,535 | 0 |
| Eligible quote updates | 504,904,757 | 504,904,757 | 0 |

- **Fidelity.** All 431 trade groups matched on 27 control measures and all 170 quote groups matched on 23. Groups covered tape, session and condition list, plus correction, size sign and TRF markers for trades or indicator list and quote state for quotes. Controls included row counts, numeric minima and maxima, and trade sums and fractional-size counts. No missing required values, date or revision mismatches, incorrect display timestamp conversions, session mismatches or unexplained exclusions were detected. These are population and grouped controls, not a row-by-row comparison.
- **Precision.** Both schemas matched the staging types. Every trade dollar value matched the decimal product. All trade reports summed to 1,964,188,788,450.607708012064 USD before exclusions. The eligible total was 815,654,724,835.553783959927 USD on 15,551,964,899.435016 shares. No comparison candidate fell outside the volume population.
- **Corrections.** The 130,002,095 ordinary reports, 1,469 canceled originals, 1,469 cancellation messages, 16 corrected originals and 16 correction messages accounted for all trade rows. No unresolved families or error pairs occurred. Both cancellation sides and the 16 correction messages contributed zero eligible rows. Thirteen corrected originals qualified once each and three fell outside the session. None qualified for comparison.
- **Session policy.** Massive's [public Update Volume table](https://massive.com/glossary/conditions-indicators) allows conditions 12 and 13. Our project excludes them from regular activity and comparison. All 8,347,552 reports carrying 12 and 7,943 carrying 13 were excluded, including 15,678 in-session reports with 12. Counts by code can overlap. All 9,054 closing prints (3,523,697,928 shares) stayed separate. The eligible counts for opening and reopening prints were 10,026 and 78. All 24,018 zero-size corrected close messages remained traceable.
- **Quotes.** All 545,584,686 normal, 12,070,125 locked, 97,807 incomplete and 56,917 crossed updates were retained. Eligibility comprised 493,903,153 normal and 11,001,604 locked updates, including all 48 flagged at-band rows. Zero incomplete or crossed updates qualified.
- **Duplicates.** Neither view flagged a redundant copy. The unchanged Bronze snapshots support reuse of the Phase 4 exact-key checks. No additional full-row deduplication was run. These checks apply only to November 30.

## Compute and billing

The refresh statements below reported 4,262.516 aggregate task-seconds across workers. This measure is separate from elapsed time and billable DBUs. The read and write figures above use the finished query-history API metrics `read_bytes` and `write_remote_bytes`. They do not measure final table footprint.

| Target | Statement ID | Aggregate task-seconds |
| --- | --- | ---: |
| Trades | `01a2721b-18fa-7024-a8b4-10d5f7b0f8d1` | 1,705.979 |
| Quotes | `01a2721b-18fa-7f1f-ab94-df1df0ca7f9e` | 2,556.537 |

No usage rows had posted for this update at the initial billing check. DBUs and billed USD are pending. Use `usage_metadata.dlt_update_id` with the update ID above and UTC usage date 2026-12-14. Account separately for interactive validation. Both Connect sessions stopped.

**Review boundary.** Staging validation passed for November 30. No interval construction, quote-age profiling or trade matching was performed.
