# Phase 3 · November 30 Bronze acceptance

**Passed December 13, 2026.** The [Phase 2 ingestion](phase_2_bronze_results.md) reconciles to the [independent exploration](nov30-exploration.md) under the [Phase 3 criteria](project_specifications.md#phase-3--bronze-acceptance). One unchanged incremental replay added zero rows. No other trading dates were admitted.

## Population checks

One aggregate query grouped each Bronze table by ticker, then compared the two sets of ticker summaries using a full outer join. It returned one summary row in 28.78 seconds, excluding session setup. The query read each Delta table once and did not read the gzip files.

| Check | Trades | Quotes |
| --- | ---: | ---: |
| Expected rows | 130,005,065 | 557,809,535 |
| Observed rows | 130,005,065 | 557,809,535 |
| Distinct tickers | 12,961 | 13,261 |
| Null conditions | 30,274,364 | 993 |
| Null indicators | N/A | 53,585,760 |
| Nulls across other source fields | 0 | 0 |
| Non-null `_rescued_data` | 0 | 0 |
| Non-null `_corrupt_record` | 0 | 0 |
| Missing or inconsistent lineage | 0 | 0 |

All 687,814,600 rows had the approved feed path and fingerprint, date 2026-11-30, original ingestion run ID and a populated ingestion timestamp. There were 12,961 shared tickers, 300 quote-only and zero trade-only. All baseline counts matched.

- One A trade at SIP `1796029249767148748` preserved `12,37` as one field, price `180.330000` and size `55.000000`.
- Both A rows at sequence `2518314` retained size `0.882840` as text.
- One A quote at SIP `1796029200001647619` matched the 178.02 bid, 185.49 ask and sizes of 100.

These checks found no unexplained loss. The [known CSV parser limitation](phase_1_pre_bronze_validation.md) still applies. Empty diagnostics cannot detect every malformed quotation.

## Replay evidence

The existing pipeline ran once from 18:43:13.225 to 18:43:51.768 Central, **38.543 seconds**. Only the ingestion attempt ID changed. Both append flows completed with no warnings or errors. The update had `full_refresh=false`. The pipeline returned to IDLE.

- Update ID `6646155c-0477-4daf-9492-a5915a9ad531`
- Replay attempt `b57d1603-f178-49e5-b830-169ce6b597b9`
- Original ingestion attempt `dba0b758-a424-45fb-a869-2d45fa673f4a`
- Both S3 HeadObject responses matched the approved manifest before and after the replay.

| Table | Unity Catalog table ID | Delta version before → after | Rows added |
| --- | --- | --- | ---: |
| trades | `dec6aa6a-c707-49db-bdf6-3ee5ec402d57` | 2 → 2 | 0 |
| quotes | `59a290ab-5399-4d07-a9f2-31307334d245` | 2 → 2 | 0 |

The replay emitted no output-row metric. Delta history independently showed no new commits to either table. The table identities and snapshots were unchanged, so the same population checks apply after replay without repeating the scans. This establishes unchanged-input idempotency only. Source replacement and new-date behavior remain outside Phase 3.

## Billing follow-up

Neither update had posted in the initial billing check. DBUs and charges are pending. The two Spark Connect validation sessions were stopped. Their usage is separate from the pipeline updates. Use the UTC billing date below and distinguish list-price cost from actual invoiced charges after credits or discounts.

```sql
SELECT u.usage_metadata.dlt_update_id AS update_id, u.sku_name, u.usage_unit,
       SUM(u.usage_quantity) AS units,
       SUM(CASE WHEN p.pricing.effective_list.default IS NULL THEN 1 ELSE 0 END) AS unpriced,
       SUM(u.usage_quantity * p.pricing.effective_list.default) AS list_usd,
       MIN(u.usage_start_time) AS first_interval, MAX(u.usage_end_time) AS last_interval
FROM system.billing.usage u
LEFT JOIN system.billing.list_prices p
  ON u.cloud = p.cloud AND u.sku_name = p.sku_name AND u.usage_unit = p.usage_unit
 AND p.currency_code = 'USD' AND u.usage_start_time >= p.price_start_time
 AND (p.price_end_time IS NULL OR u.usage_start_time < p.price_end_time)
WHERE u.workspace_id = '7474648563362691' AND u.usage_date = DATE '2026-12-14'
  AND u.usage_metadata.dlt_update_id IN (
    '436e2a4a-54a5-4d29-a418-edfa9121602c',
    '6646155c-0477-4daf-9492-a5915a9ad531')
GROUP BY 1, 2, 3
```
