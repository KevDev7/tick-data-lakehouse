# Phase 5 · Silver staging readiness

**Historical preflight.** See the [execution and acceptance results](phase_5_staging_results.md) for the completed run. The [Phase 4 report](phase_4_silver_staging_profiling.md) and [approved rules](project_specifications.md#33-silver-staging) are in `1502a11`. Staging code and fixtures are in `c6f7991`. GitHub main and the workspace Git folder were synchronized.

## Existing V1 pipeline

- [tick-data-lakehouse-v1-sdp](https://dbc-db4387fa-f176.cloud.databricks.com/pipelines/792fdda7-8282-48d6-a537-1d48f9e55392) remains triggered and serverless. Keep the Bronze root, source and checkpoint names. The second source is [pipelines/silver/definitions.py](../pipelines/silver/definitions.py). Set `tick.python_root` to the absolute workspace path of the Git folder's `pipelines` directory.
- The [transformations](../pipelines/silver/staging.py) read the managed Bronze tables as batch inputs. Both targets are fully qualified materialized views in `tick_data_lakehouse.sdp_silver`. An ordinary whole-pipeline update now includes Silver. Do not start one for a Bronze-only check.
- The validation-only update `51a7516d-1020-4342-a3cd-021ae6c9fd35` completed in 40.603 s. The planner chose append-only maintenance for both staging definitions. This does not establish future refresh cost or eligibility after source changes. The pipeline was idle afterward and the Silver schema remained empty.

## Evidence

The [reference rules](../pipelines/silver/rules.py) cover 21 observed trade codes. The [public Update Volume column](https://massive.com/glossary/conditions-indicators) allowed 18 and excluded 15, 16 and 38. The separate consolidated REST field remains unverified. Session and comparison filters are independent project decisions. The correction interpretation across tapes remains an inference.

The [fixture suite](../tests/silver_fixtures.py) passed on Databricks Connect with synthetic rows only. It covered 33 trade cases, 20 quote cases, 10 rows testing duplicates and conflicting keys, and 136 synthetic cases from the [observed code lists](../tests/phase4_combinations.json). It checked ordinary, canceled, erroneous and corrected families, unresolved pairs, boundary nanoseconds, overflow, fractional value precision, malformed inputs, locked and crossed quotes, band flags and retained invalid states. Both Spark sessions stopped.

The [preflight](../scripts/check_silver_inputs.py) verified the Phase 4 table IDs and Delta versions. The approved snapshots had zero event-key collisions. Reuse this evidence only while those snapshots remain unchanged. The [collision path](../pipelines/silver/quality.py) compares raw payloads only for suspect keys. Do not assume new revisions or dates have unique event keys.

## Execution checklist at handoff

1. Recheck the two Bronze IDs and versions immediately before a staging-only update. Stop on any change and revalidate event keys before proceeding. The standalone preflight is not automatically invoked by the pipeline.
2. With approval, select just `stg_trades` and `stg_quotes` for one normal update. No full refresh. Record elapsed time, output metrics, actual maintenance strategy and usage when available.
3. Verify 130,005,065 trades and 557,809,535 quotes remain traceable. Compare with the projected 121,524,427 volume candidates, 112,823,561 comparison candidates and 504,904,757 eligible quote updates. Reconcile exclusions, revision lineage, decimal conversions, closing prints and all correction families. Investigate discrepancies before accepting.
4. Stop at staging. Interval construction, temporal matching and all downstream work remain outside Phase 5.
