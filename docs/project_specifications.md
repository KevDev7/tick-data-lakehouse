# Tick Data Lakehouse project specifications

**V1 closed and accepted · December 13, 2026 · V2 measured · simplified code pending Databricks acceptance**

This document governs the previous-session U.S. equities dashboard and both pipeline implementations. Where earlier planning notes, the README or exploratory examples differ, use this specification. The [November 30 report](nov30-exploration.md) and [profiling notebook](../notebooks/explore_nov30.ipynb) provide evidence for the design. They do not establish pipeline performance or acceptance.

| Decision status | Where to look |
| --- | --- |
| Finalized scope, delivery and architecture | [1. Requirements](#1-requirements) |
| Finalized dashboard calculations and populations | [2. Dashboard](#2-dashboard) |
| Business rules, quality checks and transformations | [3. Processing rules](#3-processing-rules) |
| Ten materialized datasets per implementation, including candidate types | [4. Physical schemas](#4-physical-schemas) |
| Preliminary decisions and when to resolve them | [5. Open decisions](#5-open-decisions) |
| Work outside the initial scope | [6. Deferred enhancements](#6-deferred-enhancements) |
| Development order and acceptance criteria | [7. Development and acceptance](#7-development-and-acceptance) |
| Evidence and documentation | [8. References](#8-references) |

Sections 1–4 govern unless marked provisional or proposed. The [V1 summary](v1_summary.md) indexes the accepted evidence through December 3. V1 is frozen as the managed reference. The December 4 source pair remains stored and unprocessed. Source replacement testing and further replay experiments are deferred. Skip Phase 10 for V1 and proceed directly to guided classic PySpark development in Phase 11.

## 1. Requirements

### Business purpose

Trading operations analysts at an investment management firm review the previous trading day's U.S. equity activity and liquidity ahead of their 12:15 p.m. Eastern meeting. The internal Databricks AI/BI dashboard must let them:

- Identify securities with significant changes in activity versus the previous trading day. Show the measured change without claiming statistical significance or a historical anomaly.
- Compare securities and intraday periods to identify favorable and unfavorable liquidity conditions for future trading plans.
- Compare public trade prices with the prevailing top-of-book quote at **trade report time**. A SIP timestamp measures receipt by the Securities Information Processor. These comparisons cannot establish the firm's execution quality, slippage or the quote at the actual execution instant.

### Data and implementation scope

| Item | Agreed scope |
| --- | --- |
| Source | Massive U.S. stocks SIP flat files in Amazon S3, `us-east-1`. One trades file and one quotes file per session. |
| Stored dates | November 30 through December 4, 2026. Five sessions, ten compressed CSV files, approximately 65 GB compressed. |
| V1 coverage | November 30 through December 3, 2026. Four sessions, eight objects. The first pair below was used for layer-by-layer development. |
| Processing | Daily triggered batch delivery. Read compressed originals remotely on Databricks. Keep originals unchanged. No local dataset download, uncompressed staging copy or separate Parquet conversion pass. |
| Storage | Unity Catalog `tick_data_lakehouse`, read-only external location `tick_data_source`. Each implementation has its own Bronze, Silver and Gold schemas, six schemas total. |
| First implementation | Serverless Lakeflow Spark Declarative Pipelines (SDP) with Photon. Auto Loader feeds two Bronze Delta streaming tables and eight downstream materialized views. V1 ended without orchestration. |
| Second implementation | Owner-authored PySpark notebooks on classic Databricks compute. Use equivalent inputs, business logic, schemas and outputs. Lakeflow Jobs is a later learning topic. |
| Baseline | Initially materialize all ten business datasets in each implementation for inspection, validation and fair comparison. Reference and operational data are additional. |

Initial source root and relative keys, with no wildcard expansion:

```text
s3://tick-data-lakehouse-source-645968351825-us-east-1/us_stocks_sip/
  trades_v1/2026/11/2026-11-30.csv.gz
  quotes_v1/2026/11/2026-11-30.csv.gz
```

### Pipeline configurations and optional experiments

Plan for up to five versions across two implementations. V1 remains the accepted reference. V2–V5 share the classic PySpark schemas and business definitions. Compare notebook folders side by side on `main` without switching Git branches.

| Version | Configuration | Repository folder | Purpose |
| --- | --- | --- | --- |
| V1 | SDP + Serverless | `sdp/` | Preserve the managed reference |
| V2 | Traditional PySpark baseline | `pyspark/v2_baseline/` | Measure baseline performance and cost |
| V3 | Manual optimization | `pyspark/v3_manual/` | Address measured V2 bottlenecks |
| V4 | Automatic optimization | `pyspark/v4_automatic/` | Test an additional managed feature if measurements justify it |
| V5 | Combined manual and automatic optimization | `pyspark/v5_combined/` | Test the same feature with V3 if the interaction matters |

Only V2 has a classic notebook folder today. Keep Photon, Catalyst, AQE, automatic broadcast selection and cost-based optimization across all classic versions. Start V3 from V2. Create V4 from V2 and V5 from V3 only for justified experiments. See the [benchmark controls](performance_comparison.md#classic-baseline-controls).

#### Classic notebooks and shared outputs

- Each folder owns its `00_configuration.ipynb`. Use [V2 configuration](../pyspark/v2_baseline/00_configuration.ipynb) with [V2 compute settings](v2_compute.json). When creating another version, set its own `PIPELINE_VARIANT` (`v2` through `v5`) and verify the effective compute settings before running. Start V2 with 200 shuffle partitions and allow adaptive coalescing and skew handling. Keep the one-second range join. Tune V3 only against measured bottlenecks. Restrict initial Auto-Optimized Shuffle experiments to batch workloads.
- V2–V5 share one set of ten tables in `pyspark_bronze`, `pyspark_silver` and `pyspark_gold`, for example `tick_data_lakehouse.pyspark_silver.stg_trades`. Keep V1 in its separate SDP schemas. Record the variant in run notes, never in the destination or checkpoint name.
- Use `/Volumes/tick_data_lakehouse/pyspark_bronze/checkpoints/<feed>/<trading_date>` across classic variants. Run one writer at a time. Reuse accepted Bronze data when switching variants. Never reset a checkpoint to benchmark ingestion. Before changing streaming settings, check compatibility with the existing checkpoint.
- Select one approved manifest date with the optional `trading_date` task parameter (default November 30, 2026). For each feed, allow a first load when the selected date has neither rows nor a checkpoint, even if other dates exist. Replay requires rows for that date and a committed checkpoint. Investigate mismatches before writing. This presence check cannot detect partial deletion.
- [Classic Bronze](../pyspark/v2_baseline/01_bronze.ipynb) is a single Run All notebook or Jobs task. It loads its own settings and generates one UUID per attempt. It checks both source revisions before ingestion and again after the write attempts, including on failure. It uses the same Auto Loader reader as V1, then waits for trades and quotes in sequence. The [two-row fixture](../tests/notebooks/bronze_fixture.ipynb) is a separate integration test. It is never a daily dependency.
- One-time setup includes the existing checkpoint volume, the read-only S3 external location and a Unity Catalog **service credential** for the notebook or job identity. Set `SOURCE_CREDENTIAL` in the configuration notebook to its name (default `tick_data_source_metadata`). It needs access to request S3 HeadObject with checksums on the approved keys. The storage credential for Spark remains separate. Without this access, fail before writes. Do not store keys in notebooks. The local CLI remains an optional diagnostic.
- After both writes, one aggregate per Delta table checks the selected date for nonempty feeds, populated tickers, correct source lineage and clean parser diagnostics. Report row counts. Check distinct tickers, ticker overlap and optional field null counts during acceptance and compare with V1 for the same date. A validation failure blocks dependent tasks. Record validation time separately from ingestion.
- For routine runs, keep checks that protect writes and catch broken inputs, output grain and reconciliation errors. Across V2–V5, staging may reuse a clean audit per feed only for the same Unity Catalog table ID, pinned Delta version, date, approved source revision and raw event key. Use its row count for reconciliation. Otherwise audit the feed before staging and compare repeated payloads as usual. Copy the same evidence and decision logic when creating future variants. Run [Silver acceptance](../tests/notebooks/silver_acceptance.ipynb) and [Gold acceptance](../tests/notebooks/gold_acceptance.ipynb) separately after changing inputs or logic, before accepting the results. Use the same trading date and unchanged table versions throughout. These notebooks read the classic tables and can incur compute costs.
- For comparable stage tests, pin the same upstream Delta versions. Record input and output versions, variant, metrics and validation evidence before the next variant replaces a shared output date. Separate timings for reused inputs or no-op replays from fresh end-to-end processing.

### Delivery and service levels

Refresh once per trading day of new data. Massive normally makes the previous day's files available by approximately 11 a.m. Eastern the following day. Files may arrive earlier, arrive late or be replaced under the same name. Determine readiness from the actual pair for the intended date.

| Measure | Requirement |
| --- | --- |
| Processing SLA | **Provisional target of 60 minutes** from availability of both validated inputs through verified dashboard availability. Start when the later input is ready. Settle the exact provider versus project S3 boundary in [Section 5](#5-open-decisions). |
| Business deadline | Previous session visible by **12:00 p.m. Eastern** on each applicable stakeholder business day, assuming timely delivery. Report deadline attainment separately even when delivery was late. |
| Stakeholder review | **12:15 p.m. Eastern**. The meeting time does not extend the noon deadline. |
| Completion | Both feeds and every required output pass validation, the dashboard refresh completes, and the displayed trading date and refresh time are verified. |

Track provider availability, transfer completion for each feed, pipeline start, Bronze, Silver, Gold and validation completion, and dashboard readiness. Include compute startup, processing, validation and dashboard refresh in elapsed processing time. Report transfer time separately and include it in the SLA if the provider boundary is chosen. Identify upstream delay separately from processing delay. For example, 11:30 a.m. readiness and 12:15 p.m. publication meet the 60-minute target but miss noon.

Historical replays measure processing feasibility. These five sessions alone cannot establish live delivery reliability.

## 2. Dashboard

All three pages use both feeds. Display the published trading date, refresh time, units and applicable coverage. Use `NULL` for undefined ratios, missing reference values and absent price observations. Report percentages on a 0–100 scale for shares of a population. Percentage changes may be negative or exceed 100%. One basis point (bp) equals 0.01 percentage points.

### Page 1 — Daily Market Overview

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

### Page 2 — Intraday Liquidity Analysis

**One row per ticker, trading date and session minute** in `intraday_market_metrics`. Identify periods of higher or lower activity and liquidity.

- Generate the complete minute grid for the daily universe. Each bucket starts at `minute_start` and ends at the next minute or session close, whichever is earlier. A regular full day has 390 minutes.
- Show count, volume, dollar volume, VWAP, time-weighted absolute and relative spreads, bid and ask sizes, and valid quote coverage using the daily definitions at minute grain. Use actual bucket duration for the coverage denominator.
- **Five-minute rolling volume** sums the current minute and four preceding clock minutes within the session. Empty minutes remain present. Leave the first four minutes null.
- **15-minute rolling VWAP return volatility** uses the sample standard deviation of consecutive one-minute log returns, `ln(VWAP_t / VWAP_previous_minute)`, without annualization. Both observations must be present and positive. Do not bridge gaps or substitute zero returns. Require 15 valid returns from 16 consecutive prices.
- Reset both rolling windows at session boundaries. Do not carry a previous session's values into the open.

### Page 3 — Trade-Quote Analysis

**One row per ticker and trading date** in `daily_trade_quote_metrics`, with a separate breakdown by spread range in `daily_spread_range_metrics`. Describe trade prices relative to the quote at SIP report time.

| Metric | Population and calculation |
| --- | --- |
| Eligible, matched and unmatched counts | Start with comparison-eligible trades. Retain every such trade exactly once. |
| Match and unmatched rates (%) | `100 × respective count / comparison-eligible count`. |
| Average prevailing spread, USD and bp | Arithmetic mean of each matched trade's prevailing absolute and relative spread. Each matched trade has equal weight. |
| Average absolute midpoint deviation | Mean of `abs(trade price − midpoint)` in USD per share over matched trades. |
| Average normalized midpoint deviation | Mean of `10,000 × abs(trade price − midpoint) / midpoint` over matched trades. Normalize each observation before averaging. |
| Price classification percentages | `100 × class count / matched count` for each of the five classes in [Section 3](#3-processing-rules). |
| Trade count, volume and average size by spread range | Group matched trades by prevailing relative spread. Sum shares and divide by the bucket's trade count for average size. |

A trade may contribute to activity while being ineligible for comparison. Explain the difference between these populations. Exclude unmatched trades from quote-dependent statistics. Return `NULL` for percentages or averages with no denominator.

## 3. Processing rules

### 3.1 Bronze ingestion and lineage

#### Source selection and replay

- Confirm both exact keys in Section 1 before ingestion. Derive `trading_date` from the filename and verify the requested date, feed and directory. Restrict discovery to the approved files before reading rows.
- Use two triggered serverless SDP Auto Loader append flows for November 30, one per feed. Give each flow a stable name and independent SDP-managed checkpoint. Include existing files, set `cloudFiles.allowOverwrites=false` and leave source cleanup disabled.
- Preserve stable flow names and checkpoints. V1 added December 1, 2 and 3 one date at a time using nonoverlapping append flows. Verify each pair and all previously admitted revisions. December 4 is outside the accepted run set.
- An unchanged replay must add zero rows. Detect same-path replacements independently of checkpoints and hold them for controlled reprocessing. The November 30 Bronze replay passed. Controlled replacement testing is deferred.

#### CSV parsing and acceptance

- Read gzip CSV directly with headers, comma delimiter, double-quote handling, `multiLine=false`, explicit `STRING` columns in source order and inference disabled. Preserve all sessions, rows, duplicates and parsed field text. Apply no business filters. Normalize both quoted and unquoted empty fields to SQL null unless documented source semantics require a distinction. Preserve literal `NULL` as text.
- Use `PERMISSIVE` with `columnNameOfCorruptRecord=_corrupt_record`, `rescuedDataColumn=_rescued_data` and `cloudFiles.schemaEvolutionMode=rescue`. Retain detected malformed rows and rescued fields for investigation. Verify header mapping on reorder. Missing required columns block acceptance. Validate numeric text in Silver.
- Spark can silently accept malformed quotes, including an unclosed final field. Empty diagnostic columns alone cannot prove fidelity. Use synthetic tests, independent controls from exploration, ingestion counts and discrepancy investigation. Reconcile both feeds before accepting a date. Add exhaustive structural checks or another full source scan only if concrete evidence warrants it.

#### Source revisions and lineage

Keep S3 versioning disabled for development and treat originals as immutable. Retain a small manifest with one entry per observed object revision. Compute `source_file_version` once per object as SHA-256 of a deterministic serialization of the full path, last-modified timestamp in UTC, content length in bytes, ETag, checksum type and CRC32 checksum. Retain these inputs and the fingerprint together. This identifies observed metadata and cannot restore an overwritten object.

Before ingestion, compare current S3 metadata with the approved manifest. Match Spark's file path, size and modification time to that entry and attach its fingerprint and the Section 4 lineage fields to each row. Recheck all S3 metadata after ingestion. Block acceptance on a mismatch and investigate before retrying. Avoid per-row AWS calls.

### 3.2 Time, sessions and security coverage

- Preserve the original UTC Unix nanoseconds as `BIGINT`. Use SIP nanoseconds for event order, interval boundaries and matching. Derive reporting timestamps and minutes without using a lower-precision display timestamp as the join key.
- Use `America/New_York` and the trading calendar for daylight saving time, holidays and early closes. The normal reporting window is **[09:30, 16:00)** Eastern. Replace 16:00 with the actual close on shortened days.
- Keep extended hours in staging. Use SIP report time for regular metrics. Include eligible in-window opening and reopening prints in activity. Account for closing prints separately during reconciliation only. Never backdate closing prints, add auction tables or dashboard metrics, or include auctions in continuous price comparisons.
- Retain all observed securities. Use the union of symbols from both feeds, including quote-only and trade-only symbols, for daily coverage and the minute grid. No security master filter.
- Once both feeds are validated, a known interval with no eligible trades has zero count, shares and dollars, and `NULL` VWAP. A known interval with no usable quotes has zero coverage and `NULL` liquidity averages. A missing feed is a publication failure, never evidence of zero activity.

### 3.3 Silver staging

Convert source values explicitly, preserving lineage and flagging failed conversions. Parse comma-separated codes into integer arrays after CSV parsing. Use separately versioned trade conditions, quote conditions, quote indicators and correction mappings. Null codes alone do not disqualify a row. Resolve code combinations and unknowns using the relevant mappings and profiling.

Keep one standardized row per reported event. Check candidate event keys by feed, date and revision before admitting a new input. For a repeated key compare original source fields. Flag and exclude only verified redundant copies from metrics. Preserve conflicting events for investigation. Do not run unconditional full-row deduplication. The accepted November 30 revisions had no exact repeats. Preserve repeated prices and correction history.

Parse numeric codes into separate namespaces. Treat absent lists as neutral. Retain malformed or unknown values in Bronze, flag affected staging rows and exclude them from affected calculations. Apply all relevant reasons. A restrictive condition wins over a permissive modifier. Preserve zero TRF timestamps as zero and interpret them as unavailable clocks.

**Approved candidate keys** within each source revision. Revalidate on each new date. Trade ID alone and trade ticker plus sequence both repeat.

| Entity | Candidate columns |
| --- | --- |
| Underlying trade | `trading_date, ticker, exchange, trf_id, id` |
| Raw trade report | Underlying trade columns plus `sip_timestamp` |
| Quote event | `trading_date, ticker, sequence_number` |

**Trades**

| Decision | Rule |
| --- | --- |
| Basic validity | Require a valid ticker and SIP timestamp, positive price and positive size. Investigate nonpositive sizes and preserve correction evidence before applying economic filters. |
| Reconciliation | Preserve originals and follow-up messages. Exclude canceled and erroneous transactions, retain the surviving corrected transaction once, and flag unresolved relationships. Reconcile across the source date before limiting analytical populations to the session. |
| Volume eligibility | Apply session, duplicate, reconciliation and consolidated trade condition rules. Use the same surviving trades for count, volume, dollar volume and VWAP. Preserve fractional shares. |
| Comparison eligibility | Evaluate suitability for comparison at report time separately. For example, an average-price transaction can add volume without representing a contemporaneous price. Document which conditions qualify. |
| Dollar value | Multiply the decimal price by the decimal trade size before aggregation. Preserve sufficient precision through multiplication and summation. |

Reconcile by the full economic family key across the source date and revision. Require matching tape and sequence and increasing SIP time for pairs. Code 0 alone is ordinary. Exclude both reports for 8 → 10 (canceled) and 7 → 11 (error). For 1 → 12 retain only code 1 as corrected data at the original report time, subject to activity filters. Exclude corrected families from comparison. The [Massive glossary](https://massive.com/glossary/conditions-indicators) labels the correction mapping NYSE. Application to tapes 2 and 3 is an inference from the observed families. Flag unknown, unmatched, ambiguous or conflicting families as unresolved and exclude them from metrics.

| Observed trade codes | Project rule after validity and reconciliation |
| --- | --- |
| 15, 16, 38 | Official price messages. No activity or comparison. |
| 8, 12, 13 | Separate closing prints (8) and extended reports (12, 13) from standard metrics. |
| 17, 18 | In-session opening and reopening activity only. |
| 2, 7, 9, 10, 22, 27, 29, 32, 35, 52, 53 | Activity only. |
| 31 | Unconfirmed trade meaning. Retain and flag as unknown. Exclude from activity and comparison, including combinations. |
| 14, 37, 41 or absent | Permit activity and comparison when otherwise eligible. |

For comparison require ordinary code 0 and no condition outside 14, 37 and 41. The public Massive Update Volume table marks only 15, 16 and 38 as No among the 21 November 30 codes. Under the approved [Phase 9B revision](phase_9b_results.md), code 27 (stopped stock) counts toward activity when otherwise eligible, including historical December 1 rows. It never qualifies for comparison. Massive marks conditions 12 (Form T) and 13 (extended hours, sold out of sequence) as eligible for volume updates. Our regular-session dashboard excludes both by project policy, even when the SIP report arrives inside the session. The separate authenticated consolidated-field lookup remains pending. Explicit project exclusions still apply.

**Quotes**

Require a valid ticker and SIP timestamp. Classify price and size state in the order below, then apply session, condition, indicator and duplicate rules. Sizes for these source dates are shares. Do not multiply them by 100.

| Priority | Quote state | Rule | Standard two-sided liquidity |
| --- | --- | --- | --- |
| 1 | Incomplete | Any side has missing, invalid or nonpositive price or size | Exclude and count separately |
| 2 | Crossed | Bid exceeds ask | Exclude and count separately |
| 3 | Locked | Positive bid equals positive ask | Include with zero spread when otherwise eligible |
| 4 | Normal | Positive bid below positive ask | Include when otherwise eligible |

For continuous liquidity and matching permit absent conditions, 1 or 1 with 82. Exclude 2 (including 2 with 82), 13, 14, 19 and 20. Permit absent indicators, 1 and flagged at-band indicators 5 and 6. Exclude outside-band indicators 2, 3, 4, 7, 8 and 11, including the observed 11,3 combination. Flag other unknown or conflicting combinations for review. Apply the same screen to normal and locked quotes. Retain invalid updates in order so they terminate prior valid state. Preserve extended-hours state in staging only. Indicator 12 remains unknown. Flag and exclude affected rows while retaining the state transition. The three December 3 observations also contained 2 or 4.

Track input, duplicate, eligible and excluded row counts by date, feed and applicable population. Preserve all applicable exclusion reasons. Reconcile using distinct rows or a designated primary reason because reason counts can overlap.

### 3.4 Quote intervals and time weighting

Build `int_quote_intervals` once for both liquidity and trade matching.

1. Begin uncovered at the session open. Never carry in pre-market state or backfill from a future quote. Order all in-session updates, including invalid ones, within trading date and ticker by original BIGINT SIP nanoseconds then verified ascending quote sequence. At a tied instant the highest sequence sets the following state. Block acceptance on unresolved sequencing.
2. End each state at the next update or the session close for the final state. Keep only positive intervals `[start, end)` after determining the next update. Invalid states interrupt coverage until a new eligible update. Respect explicit invalidations during interruptions. Never infer halts or expiry from silence alone. Without regular updates the entire session is uncovered.
3. Calculate `spread = ask − bid`, `midpoint = (ask + bid) / 2` and `relative_spread_bps = 10,000 × spread / midpoint` for usable quotes. Undefined calculations return `NULL`.
4. Store effective intervals. For each intersecting minute, compute `overlap_ns = max(0, min(end, minute_end) − max(start, minute_start))` using nanosecond boundaries. Splitting a quote into permanently stored minute rows is unnecessary.
5. Sum eligible overlaps for valid duration. For each measure `x`, calculate `sum(x × eligible overlap_ns) / sum(eligible overlap_ns)`. Weight quote-level relative spreads directly. Invalid and uncovered periods contribute no weight. Keep their absence visible through coverage.

**Acceptance example.** In a 60-second minute, a $0.02 spread for 10 seconds, a crossed market for 30 seconds and a $0.04 spread for 20 seconds yield 50% coverage and a time-weighted spread of approximately $0.03333. The first spread ends as soon as the crossed quote arrives.

### 3.5 Matching trades to quotes

Left join comparison candidates to the shared intervals on ticker, trading date and `quote_start_ns ≤ trade_timestamp_ns < quote_end_ns`. Start with a one-second range bin of **1,000,000,000** BIGINT nanoseconds. Verify the physical range strategy and assess expansion before scaling. Binning never changes exact comparisons. See the [ordered-stream alternative](phase_6_silver_intermediate_profiling.md#join-feasibility) for future PySpark experiments.

- Use `no_preceding_state` when uncovered. Exact trade and quote SIP ties are `ambiguous_ordering` even for invalid states. There is no shared sequence order. Otherwise use `invalid_state` or `matched`. A match requires a strictly earlier quote. Keep every candidate, including distinct trades at the same time.
- Evaluate the prevailing state before filtering for quote eligibility. If it is invalid, do not search backward for an older valid state.
- Calculate `quote_age_ns = trade_timestamp_ns − original quote_timestamp_ns`. Retain age and state identifiers even for invalid and ambiguous states when available and report age distributions and match coverage. **No arbitrary age cutoff applies.** Any future limit needs a documented business or data-quality justification.
- Preserve unmatched trades with a reason, including no preceding state, invalid state or ambiguous ordering. Exclude them from comparison measures while retaining independent activity eligibility.
- For matched trades derive spread, midpoint and both deviations defined on Page 3. Classify using unrounded decimal prices. An outside-spread observation alone does not establish an error.

| Class | Predicate for trade price `p` |
| --- | --- |
| At locked price | `bid = ask = p` |
| At bid | `bid < ask` and `p = bid` |
| At ask | `bid < ask` and `p = ask` |
| Inside spread | `bid < p < ask` |
| Outside spread | `p < bid` or `p > ask`, including away from a locked price |

Assign each matched trade to one nonoverlapping spread range using unrounded relative spread in bp. The accepted ranges are `[0, 2)`, `[2, 5)`, `[5, 10)`, `[10, 20)` and `[20, ∞)`. See the [Gold results](phase_8_gold_results.md).

### 3.6 Gold aggregation and rollups

Aggregate surviving trades and eligible quote overlap contributions independently to ticker-minute grain before combining them on the complete grid. This prevents a many-to-many multiplication of activity and duration. Derive daily market metrics from minute components wherever the populations and session rules coincide. Reconcile any separately included auction components explicitly.

Sum counts and volumes. Recompute VWAP from summed dollars and shares. Recompute liquidity from summed weighted contributions and valid duration, and coverage from summed valid and applicable durations. Recompute rates from class counts and denominators. Preserve matched sums or equivalent unrounded components for trade-weighted averages. Do not average precomputed VWAPs, percentages or minute averages. Define weighting for dashboard selections spanning multiple tickers before enabling those totals.

Build both trade-quote Gold tables from `int_trades_with_quotes`. Keep ranges at their own grain so that joining them cannot silently repeat ticker-day totals.

## 4. Physical schemas

Use the following logical table names within each implementation's three schemas. Each heading defines the grain. Gold grain columns form the required unique key. Event identifiers remain candidates until validated. Both implementations must expose equivalent business schemas. Technical run identifiers and timestamps can differ.

Column groups below share the indicated type. V1 used these staging types across all four accepted sessions. Revalidate ranges, scale and integral sizes for each new date. Preserve precision through multiplication. Validate downstream division, midpoint and accumulator precision at the relevant phase and round only for presentation.

The following changes supersede the preliminary column names. They do not add parallel versions of the same measures.

| Preliminary field | Field used in this specification | Reason |
| --- | --- | --- |
| Trade `is_eligible` | `is_valid_trade`, `is_volume_eligible`, `is_trade_quote_eligible` | Validity, activity and comparison populations can differ. Quotes retain their own `is_eligible`. |
| `exclusion_reason` | `exclusion_reasons` | A single row can fail several checks. |
| `execution_classification` | `price_classification` | The comparison uses SIP report time. |
| `spread_change_pct` | `relative_spread_change_bps` | The dashboard reports the difference in basis points. |

### Bronze — trades and quotes

`trades` has one row per reported trade event, including corrections. `quotes` has one row per reported quote update. Preserve duplicates and original source order of columns. Every field in these two lists is `STRING`.

**trades · 13 source columns**

```text
ticker, conditions, correction, exchange, id, participant_timestamp, price,
sequence_number, sip_timestamp, size, tape, trf_id, trf_timestamp
```

**quotes · 14 source columns**

```text
ticker, ask_exchange, ask_price, ask_size, bid_exchange, bid_price, bid_size,
conditions, indicators, participant_timestamp, sequence_number, sip_timestamp,
tape, trf_timestamp
```

Append seven columns to both tables for **20 trades columns** and **21 quotes columns**.

| Columns | Type | Meaning |
| --- | --- | --- |
| `source_file_path`, `source_file_version` | STRING | Object location and revision identity |
| `trading_date` | DATE | Session date from source path |
| `ingestion_run_id` | STRING | Ingestion attempt that produced the row |
| `ingested_at` | TIMESTAMP | Ingestion time |
| `_rescued_data` | STRING | Unexpected fields or schema mismatches where present |
| `_corrupt_record` | STRING | Original malformed CSV row when detected by the parser |

### Silver — staging

Both `stg_trades` and `stg_quotes` contain the following fields, plus their respective fields below. Keep lineage back to the corresponding Bronze revision.

| Common columns | Type |
| --- | --- |
| `ticker`, `source_file_version`, `trading_session` | STRING |
| `trading_date` | DATE |
| `event_timestamp` | TIMESTAMP |
| `participant_timestamp`, `sip_timestamp`, `trf_timestamp`, `sequence_number` | BIGINT |
| `tape` | INT |
| `conditions` | `ARRAY<INT>` |
| `is_duplicate` | BOOLEAN |
| `exclusion_reasons` | `ARRAY<STRING>` |

**stg_trades — one row per standardized trade event.** Reconciled eligibility identifies surviving economic trades without erasing reported events.

| Additional columns | Type |
| --- | --- |
| `id`, `correction_status` | STRING |
| `price`, `size` | DECIMAL(18,6) |
| `exchange`, `correction`, `trf_id` | INT |
| `dollar_value` | DECIMAL(37,12) |
| `is_valid_trade`, `is_volume_eligible`, `is_trade_quote_eligible` | BOOLEAN |

**stg_quotes — one row per standardized quote update**, including ineligible updates.

| Additional columns | Type |
| --- | --- |
| `bid_price`, `ask_price` | DECIMAL(18,6) |
| `bid_size`, `ask_size` | BIGINT |
| `bid_exchange`, `ask_exchange` | INT |
| `indicators` | `ARRAY<INT>` |
| `quote_type` | STRING |
| `is_two_sided`, `is_at_band`, `is_eligible` | BOOLEAN |

### Silver — intermediate

**int_quote_intervals — one row per effective quote state interval**, including state changes that interrupt eligibility.

| Columns | Type |
| --- | --- |
| `ticker`, `quote_type` | STRING |
| `trading_date` | DATE |
| `quote_timestamp_ns`, `quote_sequence_number` | BIGINT |
| `quote_start_ns`, `quote_end_ns`, `quote_duration_ns` | BIGINT |
| `bid_price`, `ask_price` | DECIMAL(18,6) |
| `bid_size`, `ask_size` | BIGINT |
| `bid_ask_spread`, `quote_midpoint` | DECIMAL(20,7) |
| `relative_spread_bps` | DOUBLE |
| `is_eligible` | BOOLEAN |

**int_trades_with_quotes — one row per comparison-eligible trade**, including unmatched trades. Preserve identifying fields for the prevailing state when available. Quote-dependent measures and classifications are null when unmatched.

| Columns | Type |
| --- | --- |
| `ticker`, `trade_id` | STRING |
| `trading_date` | DATE |
| `trade_exchange`, `trade_trf_id` | INT |
| `trade_sequence_number`, `trade_timestamp_ns` | BIGINT |
| `trade_price`, `trade_size` | DECIMAL(18,6) |
| `quote_timestamp_ns`, `quote_sequence_number`, `quote_age_ns` | BIGINT |
| `bid_price`, `ask_price` | DECIMAL(18,6) |
| `bid_size`, `ask_size` | BIGINT |
| `prevailing_spread`, `quote_midpoint`, `absolute_midpoint_deviation` | DECIMAL(20,7) |
| `relative_spread_bps`, `absolute_midpoint_deviation_bps` | DOUBLE |
| `price_classification`, `spread_range`, `match_status` | STRING |
| `is_matched` | BOOLEAN |

`price_classification` describes the relationship at report time. `match_status` must distinguish unresolved ordering from other unmatched outcomes. A separate `ordering_status` string is optional if the chosen status vocabulary needs it.

### Gold — dashboard tables

All four tables include `ticker STRING` and `trading_date DATE`. All counts use `BIGINT`. See [Section 2](#2-dashboard) for units and denominators.

**Shared market metrics** in `daily_market_metrics` and `intraday_market_metrics`:

| Columns | Type |
| --- | --- |
| `trade_count` | BIGINT |
| `trading_volume` | DECIMAL(30,6) |
| `dollar_volume` | DECIMAL(38,12) |
| `vwap` | DECIMAL(24,8) |
| `avg_spread` | DECIMAL(24,8) |
| `avg_relative_spread_bps`, `avg_bid_size`, `avg_ask_size`, `valid_quote_coverage_pct` | DOUBLE |
| `valid_quote_duration_ns`, `session_duration_ns` | BIGINT |
| `spread_duration_sum`, `bid_size_duration_sum`, `ask_size_duration_sum` | DECIMAL with validated precision and scale |
| `relative_spread_duration_sum` | DOUBLE |

Duration denominators represent the portion of the session in the row, one minute or less at minute grain and the applicable session at daily grain. Weighted sums hold the measure multiplied by valid nanoseconds, accumulated before division. Supporting components may be internal if the serving grain is fixed and correct rollups remain reproducible.

| Table and grain | Additional columns | Type |
| --- | --- | --- |
| `daily_market_metrics` — ticker × date | `volume_change_pct`, `relative_spread_change_bps` | DOUBLE |
| `intraday_market_metrics` — ticker × date × minute | `minute_start` | TIMESTAMP |
| `intraday_market_metrics` | `rolling_volume` | DECIMAL(30,6) |
| `intraday_market_metrics` | `rolling_volatility` | DOUBLE |

**daily_trade_quote_metrics — ticker × date.** Here `eligible_trade_count` always means comparison eligibility.

| Additional columns | Type |
| --- | --- |
| `eligible_trade_count`, `matched_trade_count`, `unmatched_trade_count` | BIGINT |
| `match_rate_pct`, `unmatched_rate_pct` | DOUBLE |
| `avg_prevailing_spread`, `avg_absolute_midpoint_deviation` | DECIMAL(24,8) |
| `avg_relative_spread_bps`, `avg_absolute_midpoint_deviation_bps` | DOUBLE |
| `at_bid_count`, `at_ask_count`, `inside_spread_count`, `outside_spread_count`, `at_locked_price_count` | BIGINT |
| `at_bid_pct`, `at_ask_pct`, `inside_spread_pct`, `outside_spread_pct`, `at_locked_price_pct` | DOUBLE |

**daily_spread_range_metrics — ticker × date × spread range.** Only matched trades enter these buckets.

| Additional columns | Type |
| --- | --- |
| `spread_range` | STRING |
| `spread_range_sort` | INT |
| `trade_count` | BIGINT |
| `trading_volume` | DECIMAL(30,6) |
| `avg_trade_size` | DECIMAL(24,8) |

### Supporting data outside the ten business datasets

- **`dim_trading_calendar`** — one row per calendar date. `trading_date DATE`, `is_trading_day BOOLEAN`, `previous_trading_date DATE`, `session_open TIMESTAMP`, `session_close TIMESTAMP`, `session_duration_minutes INT`, `is_early_close BOOLEAN`. Use exchange holidays and session boundaries. Nontrading dates have no active session.
- **Reference mappings** — versioned files or small tables for the four code families in Section 3.3. Retain the code, family, meaning, relevant feed or tape, applicable rules and source version. Avoid per-event API lookups.
- **`pipeline_runs`** — proposed audit table for future orchestration. Proposed grain is one run attempt per date and implementation. Include `run_id`, `trading_date`, `pipeline_variant`, `status`, source revisions, provider and transfer timestamps, `source_available_at`, `started_at`, `completed_at`, `source_trade_rows`, `source_quote_rows`, `eligible_trade_rows`, `eligible_quote_rows`, `matched_trade_rows`, stage and total durations in seconds, `sla_met` and `business_deadline_met`. Identify the eligibility population behind each count. Associate cost when billing data is available. Collect basic timings from Phase 2 without waiting for this table.

## 5. Open decisions

The execution reports resolve the V1 design questions. The remaining decisions concern future operating conditions and classic compute.

| Resolve by | Evidence needed and decision |
| --- | --- |
| Gold, settled for V1 | See [Gold acceptance](phase_8_gold_results.md) for spread ranges, complete rolling windows, precision and aggregation checks. Unequal sessions remain untested. |
| Incremental behavior, observed | [December 3](phase_9c_december_3_results.md) confirmed eight complete recomputations with zero reported fingerprint changes. |
| Future operations | Define the SLA start boundary, calendar, recovery, revision selection, publication and monitoring thresholds before claiming production readiness. |
| Phases 11–12 | Choose classic ingestion strategy, document differences from SDP, verify equivalent work, measure refresh behavior, and select compute and tuning based on results. |

## 6. Deferred enhancements

The following are outside the agreed initial deliverable. Reconsider them only if business needs or measurements justify the work.

- Relative volume (RVOL), additional historical data and historical anomaly detection.
- Time-weighted displayed dollar depth, optional volume-per-minute session comparisons and additional spread change displays.
- Participant-time matching, private order or fill analytics and an enterprise security master.
- Continuous real-time operation, extra intermediate file conversions and experimental configurations beyond V1–V5.

Operational audit storage, automated publication and recovery, monitoring thresholds and detailed performance profiling **remain planned** in later phases. Basic timing, manual validation and unchanged-input replay testing start earlier.

## 7. Development and acceptance

Phases 1–9 document the V1 build and its acceptance criteria. V1 development has ended. The next learning phase is [Phase 11](#phase-11--classic-pyspark-implementation).

### Phase 1 — Pre-Bronze validation

**Design accepted December 13, 2026.** See the [validation report](phase_1_pre_bronze_validation.md) for evidence and runtime limitations.

Confirm the two input objects, parser behavior, lineage, revision tracking and one-date ingestion design. Identify independent source controls.

**Accept when** both layouts and paths are verified, parser tests cover quoted lists, empty fields, malformed input and schema drift, and the design can identify each revision, isolate November 30 and later add dates without duplicating it.

### Phase 2 — Bronze implementation

First test the real Auto Loader reader with small isolated fixtures wherever practical. Cover quoted lists, empty fields, literal `NULL`, malformed quotes, missing and extra fields, reordered headers, date isolation and unchanged replay. Record any untested behavior and investigate discrepancies before the full run.

The first V1 build isolated November 30 and recorded each stage separately. Use the saved reports for comparison. Do not run further paid V1 pipeline updates or validation experiments.

**Accept when** the 20-column trades and 21-column quotes tables are inspectable, source fields are strings, lineage is populated, both revisions match the manifest before and after ingestion, rescued fields and detected malformed rows are accounted for, and only November 30 was ingested.

### Phase 3 — Bronze acceptance

Use the [independent November 30 baseline](nov30-exploration.md) for the profiled source revisions. Compare counts, ticker coverage, nulls and sample values. Rerun unchanged inputs and repeat the checks.

| Check | Trades | Quotes |
| --- | ---: | ---: |
| Source rows | 130,005,065 | 557,809,535 |
| Source columns before metadata | 13 | 14 |
| Distinct tickers | 12,961 | 13,261 |
| Null conditions | 30,274,364 | 993 |
| Null indicators | Not applicable | 53,585,760 |

**Accept when** the original 687,814,600 rows reconcile, all 12,961 shared symbols and 300 quote-only symbols are accounted for, and no unexplained parsing loss or changes remain. Verify values such as `12,37` in one conditions field, `0.882840` as text and `1796029249767148748` intact. An unchanged rerun adds no duplicate rows. Investigate a changed revision separately before applying historical totals to it.

### Phase 4 — Profile for Silver staging

Use accepted Bronze tables for the numeric, uniqueness, duplicate, correction, code, session and auction investigations. Inspect examples including A sequence 2518314 and AA sequence 2518334.

**Accept when** type and key decisions have evidence, mappings cover observed combinations or define an explicit unresolved outcome, and eligibility rules specify how affected trades, quotes and auctions flow into each metric.

### Phase 5 — Implement Silver staging

Materialize `stg_trades` and `stg_quotes`. Validate source lineage, casting, classifications, reconciliation and eligibility by population.

**Accept when** all events reconcile to Bronze, conversions have no silent precision loss or overflow, exclusions have reasons, and duplicates, corrections and invalid quotes remain traceable. Canceled and erroneous transactions contribute zero, corrected trades count once, and verified duplicates do not inflate metrics. Preserve legitimate updates with unchanged prices.

### Phase 6 — Profile for Silver intermediate

Investigate timestamp ties, quote age, intervals and the feasibility of point-in-interval matching. Check ambiguous ordering, session edges, inactive symbols and invalid state transitions.

**Accept when** opening, closing, ties, gaps, invalidation and coverage rules are documented, matching is feasible, and the age policy is supported by evidence. Keeping the prevailing valid state without a cutoff is an acceptable outcome.

### Phase 7 — Implement Silver intermediate

Materialize `int_quote_intervals` and `int_trades_with_quotes`. Reuse the same quote history for matching and liquidity.

**Accept when** all [Phase 7 acceptance criteria](phase_6_silver_intermediate_profiling.md#phase-7-acceptance-proposal) are met.

- Verify one positive interval per distinct regular ticker-time, adjacent through close without overlaps, valid + invalid + initial uncovered time equal to scheduled time per symbol, including zero-update symbols. Reproduce the 50% coverage example.
- Reconcile exactly 112,823,561 November 30 candidate report keys and rows with all four outcomes. No missing, extra, duplicate, future, fallback or ambiguous matches. Require positive exact matched ages, one class and bucket per match, correct unrounded measures, and null comparison measures on unmatched rows.
- Check boundary and tie fixtures, compare dense and sparse trade keys with an independent ordered reference, and inspect planned and actual join expansion, refresh strategy, timings, I/O, spill and cost when available.

### Phase 8 — Profile and implement Gold

Resolve Section 5's Gold decisions and materialize all four Gold tables. Check sparse trading, empty minutes, zero denominators and full minute coverage.

**Accept when** all of the following hold:

- Each table has unique keys at its declared grain. Minute rows match the selected daily universe and calendar. Rolling windows reset, respect clock time and never turn missing prices into zero returns.
- Minute counts, volumes and dollars reconcile to corresponding daily populations. VWAP equals total dollars divided by total shares when defined. Weighted liquidity reconciles to duration components. Coverage stays within 0–100%.
- Bucket counts and volumes sum to matched counts and matched volume. Class counts sum to matched trades. Class percentages sum to 100% within rounding when matches exist. Match and unmatched rates reconcile when comparisons exist.
- Missing prior-session values, zero activity, no quote coverage and undefined calculations behave as specified. Trade-only and quote-only securities remain visible.

### Phase 9 — Dashboard and multi-day validation

The [November 30 dashboard](phase_9a_dashboard.md), [December 1 update](phase_9b_results.md), [December 2 correction](phase_9c_december_2_results.md) and [December 3 experiment](phase_9c_december_3_results.md) are accepted.

#### 9A — November 30 dashboard

Connect the three AI/BI pages in Section 2 to the four accepted Gold views. Use November 30 only and leave upstream tables unchanged.

**Accept when** the pages render, totals reconcile to [Phase 8](phase_8_gold_results.md), ticker controls work, and the session, refresh time, coverage and units are clear. Verify an active and an inactive example, including null changes, rolling warm-up, missing volatility and undefined rates.

#### 9B — December 1 incremental validation

Admit December 1 only. Verify both feeds and actual view maintenance strategies against the first build, including the floating-point planning findings. Adapt the dashboard date, minute labels and refresh time to the selected session.

**Accept when** December 1 reconciles, November 30 remains unchanged, windows reset, and both changes compare with November 30 for the same ticker. Verify missing comparisons and zero divisors remain null.

#### 9C — December 2 and 3 incremental experiments

For this consecutive full-session week, use the prior calendar day as the previous trading session. Outside this sample use the session calendar to handle weekends, holidays and early closes. Keep downstream definitions stable as dates are admitted. Enforce exact revisions at Bronze ingestion and in preflight and acceptance checks.

**Accepted scope.** Both feeds reconciled for each date. Historical appends were zero, earlier business outputs reconciled with the approved code 27 correction, and day-over-day changes used the immediately preceding session. The December 3 update kept downstream definitions unchanged.

**Deferred checks.** December 4, further replay comparisons and controlled replacement are outside V1 acceptance. Future replacement testing should preserve original files, select one intended revision per feed, verify reruns do not lose or duplicate rows and recompute affected dates and dependent comparisons, including the following trading day.

### Phase 10 — Orchestration and publication

**Skipped for SDP.** These operational requirements remain a future reference. V1 has no orchestration or automated publication.

Automate dependencies, input readiness, validation, retries, recovery, backfills, audit capture, monitoring and dashboard refresh. Publish a date only after all required outputs pass together. Preserve the previous successful publication on failure, including a failed revision of an existing date.

**Accept when** missing feeds, missing required columns, duplicate Gold keys, trade multiplication and failed reconciliations prevent partial publication. Individual crossed quotes, null optional indicators and unmatched trades receive their documented treatment. Test a failed run and safe retry. The audit distinguishes upstream delay, SLA attainment and noon attainment. Verify the refreshed dashboard itself, including cached results, before declaring success.

### Phase 11 — Classic PySpark implementation

The [revised V2 compute configuration](v2_compute.json) supersedes the [December 14 development settings](v2_compute_original.json) for future comparisons. Reuse November 30 Bronze for the next approved Silver and Gold measurement. Preserve both checkpoints. Confirm Predictive Optimization and automatic liquid clustering are off for controlled classic runs and document any existing physical layout. Leave environment variables empty. Before benchmarking, record the resolved runtime build, access mode and effective Spark settings alongside the run results. This snapshot documents the requested settings only.

The owner runs the notebooks and develops subsequent stages with step-by-step guidance. Begin with one trading date when ready. Each processing notebook must initialize its own dependencies and run from a fresh session with Run All. Read materialized upstream tables and fail on invalid inputs. For future Jobs, use task dependencies and a single concurrent run. Keep fixtures, profiling and benchmarking outside the daily path. Review each transformation and execution plan together, then inspect Spark UI stages, tasks, shuffle, spill and costs before tuning. Compute provisioning and execution require separate direction.

Reproduce all ten materialized datasets on classic compute with equivalent reference rules, input revisions and dashboard semantics. Either use equivalent ingestion or explicitly document and measure a batch manifest alternative. Use the applicable data and correctness checks from Phases 1–9. Compare against the four accepted V1 sessions where coverage overlaps.

**Accept when** equivalent inputs yield equivalent business schemas, keys, populations, counts, decimal measures, missing-value behavior, corrections, classifications and Gold outputs. Compare floating-point results with agreed tolerances. Document any physical or ingestion differences before comparing costs.

### Phase 12 — Benchmark and optimize

Use recorded V1 results as the managed reference and establish V2 before tuning. Compare like-for-like daily runs and backfills separately. Identify differences in work performed, including historical recomputation. Do not infer an unmeasured V1 backfill result. Use two fixed workers for the full-scale classic baseline. One worker is optional for small development tests. Additional full-scale worker-count experiments require separate approval.

For optimization comparisons, keep worker count and input revisions fixed. Document V2 defaults, including optimizations already active. Record the version in `pipeline_variant` and the actual settings for each run.

| Comparison | Question |
| --- | --- |
| V3 vs V2 | What did manual tuning of the measured bottleneck change? |
| V4 vs V2 and V3 | How does Databricks-assisted tuning perform against the baseline and manual tuning? |
| V5 vs V3 and V4 | Do the approaches complement each other, overlap or introduce a regression? |

- Repeat comparable runs across dates. Measure startup, individual gzip reads and Bronze writes, Silver, Gold, validation, dashboard refresh and query latency, and end-to-end time. Evaluate concurrent feed ingestion where practical. A single ordinary gzip stream limits source-read parallelism.
- Inspect execution plans, Spark UI and refresh history for task duration, skew, shuffle, spill, utilization and full recomputation. Separate managed allocation from fixed-worker comparisons.
- Include driver, workers, Databricks usage, infrastructure, startup, retries and failed attempts in attributable cost per successful run. Avoid double counting costs included in managed pricing.
- Tune a measured bottleneck. Test changes such as materialization, partitioning or join strategy individually against a correct baseline. Recheck equivalent output after each change.

**Accept when** all tested configurations produce equivalent business outputs and the results isolate the runtime and cost effects of the changes tested. Document why any optional comparisons were skipped. Identify the lowest-cost tested configuration that reliably meets the provisional SLA with adequate headroom, or explicitly document that none did. Report runtime variation, deadline attainment, cost, evidence for each optimization and limits of the sample, including the four accepted V1 sessions. No worker count or performance outcome is predetermined.

## 8. References

- **Project evidence.** [November 30 exploration](nov30-exploration.md) and [saved notebook results](../notebooks/explore_nov30.ipynb).
- **Massive source semantics.** [Flat files](https://massive.com/docs/flat-files/stocks/overview), [availability and replacements](https://massive.com/knowledge-base/article/what-time-are-massives-flat-files-ready-each-day), [trades](https://massive.com/docs/rest/stocks/trades-quotes/trades), [quotes](https://massive.com/docs/rest/stocks/trades-quotes/quotes), [fractional shares](https://massive.com/blog/massive-now-returns-fractional-share-precision) and [quote size units](https://massive.com/blog/change-stocks-quotes-round-lots-to-shares).
- **Market rules.** [NYSE calendar](https://www.nyse.com/markets/hours-calendars), [auction hours](https://www.nyse.com/trade/trading-information), [conditions, corrections and indicators](https://massive.com/glossary/conditions-indicators), [trade eligibility](https://massive.com/blog/understanding-trade-eligibility), [VWAP](https://massive.com/knowledge-base/article/how-is-a-stock-bars-vwap-calculated-and-why-can-it-fall-outside-the-high-and-low) and [quote codes](https://massive.com/knowledge-base/article/how-do-i-look-up-what-a-stock-quote-condition-code-means).
- **Databricks ingestion and execution.** [Auto Loader FAQ](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/faq), [schema and rescue behavior](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/schema), [decimal types](https://docs.databricks.com/aws/en/sql/language-manual/data-types/decimal-type), [range joins](https://docs.databricks.com/aws/en/optimizations/range-join) and [incremental refresh](https://docs.databricks.com/aws/en/ldp/incremental-refresh/).
- **Operations.** [Pipeline expectations](https://docs.databricks.com/aws/en/ldp/expectations), [dashboard caching](https://docs.databricks.com/aws/en/dashboards/caching) and [AWS guidance on Spark input parallelism](https://docs.aws.amazon.com/prescriptive-guidance/latest/tuning-aws-glue-for-apache-spark/parallelize-tasks.html).
