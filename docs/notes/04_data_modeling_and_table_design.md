# Data modeling and table design

[Overview](00_project_overview.md) · [Project specifications](../project_specifications.md)

**Grain** answers what one row represents. A **key** identifies that row. A composite key uses multiple columns. Verify source identifiers before relying on them for deduplication.

The catalog `tick_data_lakehouse` contains three schemas per implementation. V1 uses the SDP schemas. V2–V5 share the classic PySpark schemas. Prefix physical output names with the version, such as `v2_stg_quotes`. The tables below use logical names. Initially materialize all ten datasets in each implementation to inspect and reconcile each stage.

## Bronze — source events

| Table | One row represents | Why keep it? |
| --- | --- | --- |
| `trades` | One reported trade event in a source revision | Retain every report, including cancellations and corrections. |
| `quotes` | One reported quote update in a source revision | Preserve the complete sequence of valid and invalid states. |

The source file revision identifies the input. An ingestion run identifies the attempt. Neither identifies one market event.

## Silver — staged events and intervals

| Table | One row represents | Main responsibility |
| --- | --- | --- |
| `stg_trades` | One standardized trade report | Parse types and conditions, reconcile corrections and mark surviving trades for each analytical use. |
| `stg_quotes` | One standardized quote update | Classify two-sided, incomplete, locked and crossed states while retaining invalidating updates. |
| `int_quote_intervals` | One effective quote state over a time interval | Supply durations for liquidity and the prevailing state for price comparisons. |
| `int_trades_with_quotes` | One comparison-eligible trade, even when unmatched | Preserve the trade, match status, quote age, price classification and deviations. |

### Identifying events

**Candidate identifiers within a source revision.** None is a proven source primary key.

| Entity | Candidate columns |
| --- | --- |
| Underlying trade | `trading_date, ticker, exchange, trf_id, id` |
| Raw trade report | Underlying trade columns plus `sip_timestamp` |
| Quote event | `trading_date, ticker, sequence_number` |

The [staging profile](../phase_4_silver_staging_profiling.md) found that trade ID alone and ticker plus trade sequence can repeat. Revalidate the keys above for new revisions. Keep correction history distinct from exact duplicates.

## Gold — dashboard grains

| Table | Unique key | Serves |
| --- | --- | --- |
| `daily_market_metrics` | `ticker, trading_date` | Daily activity and time-weighted liquidity |
| `intraday_market_metrics` | `ticker, trading_date, minute_start` | Complete session grid, minute measures and rolling windows |
| `daily_trade_quote_metrics` | `ticker, trading_date` | Match coverage and trade-weighted price comparisons |
| `daily_spread_range_metrics` | `ticker, trading_date, spread_range` | Count, shares and average trade size by spread range |

**Why separate the two ticker-day tables?** Activity and quote comparison have different eligibility rules. Their trade counts can legitimately differ. A ticker-day can also have several spread ranges. Joining that breakdown directly to daily totals would repeat the totals once per bucket.

## Supporting datasets

- `dim_trading_calendar` has one row per calendar date. It supplies session boundaries and the previous trading date.
- Versioned reference mappings define trade conditions, quote conditions, indicators and corrections for each applicable feed.
- `pipeline_runs` tracks an attempt by date and implementation with the configuration, source revisions, status and timing. Add it during orchestration.

The [architecture diagram](00_project_overview.md#architecture) traces the dependencies.

---

[← Processing SLA and data delivery](03_processing_sla_and_data_delivery.md) · [Physical table schemas and column definitions →](05_physical_table_schemas.md)
