# November 30, 2026 · Massive US equities

[Exploration notebook](../notebooks/explore_nov30.ipynb) · Databricks serverless via Databricks Connect 18.3.9, Python 3.12, profile `tick-data-lakehouse`. The CLI identity check and remote range test passed earlier. Both S3 objects were readable through Spark.

In VS Code select **Tick Data Lakehouse (.venv-tick-connect)**. Run the connection and preview cells for headers and examples. Duplicate screening uses limited prefixes. Each full scan reads one complete gzip file and returns per-symbol summaries from Databricks. Run the disconnect cell when finished. No source files are staged locally and no tables are written.

## Inputs and parsing

Under `s3://tick-data-lakehouse-source-645968351825-us-east-1/us_stocks_sip/` the only inputs are

- `trades_v1/2026/11/2026-11-30.csv.gz`
- `quotes_v1/2026/11/2026-11-30.csv.gz`

Read headers as strings with CSV quoting enabled and schema inference off. Numeric checks use explicit conversions. Keep identifiers as strings and timestamps as signed 64-bit integers. Preserve the original nanoseconds for ordering even when displaying local time.

| Columns | Observed fields |
| --- | --- |
| Shared | ticker, conditions, participant_timestamp, sequence_number, sip_timestamp, tape, trf_timestamp |
| Trades only (13 total) | correction, exchange, id, price, size, trf_id |
| Quotes only (14 total) | ask_exchange, ask_price, ask_size, bid_exchange, bid_price, bid_size, indicators |

A trade in A at SIP `1796029249767148748` had price 180.330000, size 55.000000 and conditions `12,37` in one field. An A quote at SIP `1796029200001647619` showed 178.02 bid and 185.49 ask, both sizes 100. Earlier records showed zeros on both sides. These examples illustrate encoding and do not establish typical spreads.

## Duplicate screening

| First 100,000 parsed rows per file | Symbols | Excess identical rows | Excess ticker/sequence keys |
| --- | ---: | ---: | ---: |
| Trades | 22 | 0 | 2 |
| Quotes | 7 | 0 | 0 |

The prefixes favor early alphabetical symbols. Full-day duplicate rates are unknown. A sequence 2518314 and AA sequence 2518334 each appeared twice with the same trade ID within the pair, correction values 8 and 10, and different SIP times. The A trade size was 0.882840. Retain decimal sizes and preserve correction history. Confirm code semantics before deciding which trades contribute to volume or VWAP.

## Full-day trades

The file contains **130,005,065 records across 12,961 tickers**. The smallest ticker had one record and the median had 642. The busiest were NVDA (2,977,727), ANT (2,295,328), SNDK (1,939,833), SOXL (1,888,442) and MU (1,195,618). These are event counts before any eligibility rules.

SIP times ran from 04:00:00.001252339 to 20:00:08.761330262 New York time. All had 19 digits and fell on November 30. Using the provisional 09:30 inclusive to 16:00 exclusive window, 121,569,800 records were inside and 8,435,265 outside. Decide separately how to handle closing prints.

| Trade check | Rows |
| --- | ---: |
| Null conditions (only column with nulls) | 30,274,364 |
| Multiple condition codes | 44,118,752 |
| Failed numeric conversions in checked fields | 0 |
| Nonpositive price | 0 |
| Nonpositive size | 24,018 |
| Fractional size | 6,517,833 |
| Nonzero correction | 2,970 |
| Zero TRF timestamp | 68,120,116 |
| Participant time later than SIP | 5,286 |
| SIP more than one second after participant | 1,591,454 |

Checks can overlap. A zero TRF timestamp is distinct from a null and should be investigated as a possible missing-value marker. A large timestamp gap alone does not establish bad data.

## Full-day quotes

The file contains **557,809,535 records across 13,261 tickers**. All 12,961 traded symbols appeared in quotes, with 300 quote-only symbols. This does not guarantee a usable quote at each trade time. The minimum was seven records per ticker and the median was 5,155. The busiest were QQQ (8,946,448), SOXL (6,802,848), XLK (5,324,206), SPY (5,254,490) and SQQQ (4,913,712).

SIP times ran from 01:30:01.011642220 to 20:55:04.429262877 New York time. All had 19 digits and fell on November 30. The provisional window included 505,202,199 quotes and excluded 52,607,336.

| Quote check | Rows |
| --- | ---: |
| Null conditions | 993 |
| Null indicators | 53,585,760 |
| Nulls in any other field | 0 |
| Failed numeric conversions in checked fields | 0 |
| Multiple condition codes | 10,637 |
| At least one nonpositive price | 96,861 |
| Both prices zero (included above) | 69,312 |
| Locked (equal positive bid and ask) | 12,070,125 |
| Crossed (bid above positive ask) | 56,917 |
| At least one nonpositive size | 97,807 |
| Zero TRF timestamp | 557,809,535 |
| Participant time later than SIP | 15,010 |
| SIP more than one second after participant | 186 |

## Decisions before transformation

1. Should the dashboard default to regular hours with separate extended-hours coverage? Define whether the close belongs in the last interval and whether to include quote-only symbols in coverage metrics.
2. Which trade conditions, corrections and nonpositive sizes qualify for volume, dollar volume and VWAP? Preserve the raw counts alongside eligible counts so exclusions are visible.
3. Should locked quotes count as zero spread? They account for 2.16% of quote events. Report crossed and missing-side events separately. Decide whether to weight spreads by update or by elapsed time, since frequent updates can dominate the former.
4. For trade matching, choose the clock and a maximum quote age. A SIP-time match would use the latest eligible quote known by the trade's SIP time. Execution-time analysis needs a separate decision on participant timestamps and delayed reports. Measure unmatched trades before publishing any matched metric.

All counts describe this date only. The session window is exploratory. No eligibility filters were applied to the daily totals.
