# Physical table schemas and column definitions

[Overview](00_project_overview.md) · [Project specifications](../project_specifications.md)

Use the following logical table names within each implementation's three schemas. Each heading defines the grain. Gold grain columns form the required unique key. Event identifiers remain candidates until validated. Both implementations must expose equivalent business schemas. Technical run identifiers and timestamps can differ.

Column groups below share the indicated type. **Decimal precision and scale are proposed**, as are numeric code ranges, integral quote sizes, accumulator storage types and the exact source revision representation. Validate them before use. Test intermediate arithmetic, sums, division and rounding for overflow and loss of precision. Use explicit decimal scales, including enough digits for a half-tick midpoint. Preserve precision through aggregation and round only for presentation.

## How to read the types

- A source size such as `0.882840` stays text in Bronze. The proposed Silver type `DECIMAL(18,6)` reserves six fractional digits, enough for that example. Check all values before fixing the scale.
- An original SIP timestamp such as `1796029249767148748` stays an integer in Silver. Use the reporting timestamp for display and the nanosecond integer for temporal comparisons.
- An interval clipped to 09:30 may refer to an earlier quote. Keep `quote_timestamp_ns` for age and `quote_start_ns` for the effective boundary.

## Bronze — trades and quotes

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

Append to both tables:

| Columns | Type | Meaning |
| --- | --- | --- |
| `source_file_path`, `source_file_version` | STRING | Object location and revision identity |
| `trading_date` | DATE | Session date from source path |
| `ingestion_run_id` | STRING | Ingestion attempt that produced the row |
| `ingested_at` | TIMESTAMP | Ingestion time |
| `_rescued_data` | STRING | Unexpected fields or schema mismatches where present |

## Silver — staging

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
| `is_two_sided`, `is_eligible` | BOOLEAN |

## Silver — intermediate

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

## Gold — dashboard tables

All four tables include `ticker STRING` and `trading_date DATE`. All counts use `BIGINT`. See [dashboard definitions](01_business_requirements.md) for units and denominators.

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

## Supporting data outside the ten business datasets

- **`dim_trading_calendar`** — one row per calendar date. `trading_date DATE`, `is_trading_day BOOLEAN`, `previous_trading_date DATE`, `session_open TIMESTAMP`, `session_close TIMESTAMP`, `session_duration_minutes INT`, `is_early_close BOOLEAN`. Use exchange holidays and session boundaries. Nontrading dates have no active session.
- **Reference mappings** — versioned files or small tables for the four code families in [the staging rules](02_business_rules_and_data_quality.md). Retain the code, family, meaning, relevant feed or tape, applicable rules and source version. Avoid per-event API lookups.
- **`pipeline_runs`** — operational audit table introduced during orchestration. Proposed grain is one run attempt per date and implementation. Include `run_id`, `trading_date`, `pipeline_variant`, `status`, source revisions, provider and transfer timestamps, `source_available_at`, `started_at`, `completed_at`, `source_trade_rows`, `source_quote_rows`, `eligible_trade_rows`, `eligible_quote_rows`, `matched_trade_rows`, stage and total durations in seconds, `sla_met` and `business_deadline_met`. Identify the eligibility population behind each count. Associate cost when billing data is available. Collect basic timings from Phase 2 without waiting for this table.

---

[← Data modeling and table design](04_data_modeling_and_table_design.md) · [Transformation logic and metric calculations →](06_transformation_logic_and_metrics.md)
