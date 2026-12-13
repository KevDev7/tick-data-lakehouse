# Phase 1 — Pre-Bronze validation

**December 13, 2026 · Design accepted for V1, serverless SDP**

The November 30 inputs and proposed Bronze design passed the Phase 1 checks. The next step is to test Auto Loader on small fixtures wherever practical. No production pipeline, streaming table or checkpoint was created or run. Full-day Bronze acceptance and replay remain open.

The [project specifications](project_specifications.md#31-bronze-ingestion-and-lineage) govern implementation. This report records the Phase 1 evidence and the decisions approved after review.

## Source controls

Both files under the [agreed S3 root](project_specifications.md#1-requirements) were readable from Databricks serverless. Spark's path, size and modification time matched S3. Both headers matched the expected names and order.

| Control | Trades | Quotes |
| --- | ---: | ---: |
| Relative key | `trades_v1/2026/11/2026-11-30.csv.gz` | `quotes_v1/2026/11/2026-11-30.csv.gz` |
| Compressed bytes | 3,133,056,714 | 9,966,801,438 |
| Last modified UTC | 2026-12-11 22:51:45 | 2026-12-11 22:57:22 |
| Source columns | 13 | 14 |
| Prior full-day rows | 130,005,065 | 557,809,535 |
| Prior distinct tickers | 12,961 | 13,261 |

The [November 30 exploration](nov30-exploration.md) supplied the full-day controls. Phase 1 reused those results and ran bounded source reads and synthetic tests remotely. No full scan was repeated, no source files were downloaded and all validation Spark sessions were stopped.

## Observed behavior

### Sample fidelity and schema drift

All 135 fields across five trades and five quotes matched the expected parsed values. Quoted lists such as `"12,37"` stayed in one field. The strings `180.330000`, `55.000000` and `1796029249767148748` retained their digits. Empty quote indicators became null. Neither sample produced corrupt or rescued data.

In separate batch CSV tests, omitting `price` from the supplied trades schema placed `180.330000` in `_rescued_data` without shifting adjacent values. Reversing the supplied order of `ticker` and `conditions` still returned `A` and `12,37` under the correct names. These tests changed the reader schema only. Auto Loader behavior remains to be verified.

### Synthetic CSV tests

| Three-column fixture | PERMISSIVE | FAILFAST |
| --- | --- | --- |
| Valid quoted list | Parsed as one field | Accepted |
| Missing or extra field | Flagged as corrupt | Rejected |
| Unclosed quote in middle field | Flagged as corrupt | Rejected |
| Unclosed quote in last field | Accepted silently | Accepted silently |
| Unexpected quote inside unquoted text | Accepted silently | Accepted silently |
| Nonnumeric text in a string field | Preserved | Accepted |

Spark parsed the final field of `A,12,"0.882840` as `0.882840` despite the missing closing quote. Even `unescapedQuoteHandling=RAISE_ERROR` accepted this example. A separate structural expression classified all 24 synthetic cases at the actual 13- and 14-column widths. That experiment does not establish full-file correctness or justify a second gzip pass.

Both `A,,100` and `A,"",100` produced a null middle field by default. `A,NULL,100` preserved the four letters as text. A distinct null sentinel could separate the empty forms in the in-memory parser. The approved design uses standard normalization.

### Revision and date selection

S3 versioning was disabled. Both objects had multipart ETags and composite CRC32 checksums, with no version IDs. Candidate metadata fingerprints were calculated and the underlying metadata was unchanged on recheck. No ingestion occurred between checks.

Synthetic filename tests selected two November files and eight December files with no overlap and excluded three unrelated names. This demonstrated separation of the two sets. Individual December admission, actual file discovery, checkpoint persistence and replay still require runtime tests.

## Approved decisions

1. **Parsing.** Use explicit string fields, quote-aware CSV, `PERMISSIVE`, `_corrupt_record`, `_rescued_data` and `cloudFiles.schemaEvolutionMode=rescue`. Investigate unexpected fields and detected malformed rows. Missing required columns block acceptance.
2. **Fidelity.** Use synthetic tests, sample comparisons and independent reconciliation. Investigate discrepancies even when both diagnostic columns are empty. Require evidence before adding exhaustive structural validation or another full-source scan.
3. **Nulls.** Normalize quoted and unquoted empty fields to SQL null unless documented source semantics require a distinction. Preserve literal `NULL` text and retain the original compressed files unchanged.
4. **Manifest.** Compute SHA-256 once per object over consistently encoded path, UTC last-modified time, byte length, ETag, checksum type and CRC32 checksum. Retain the inputs and fingerprint in a small manifest. Compare S3 metadata before and after ingestion and match Spark file metadata during ingestion. Hold a changed revision for investigation.
5. **Immutability.** Leave S3 versioning disabled during development. The fingerprint identifies observed metadata. It cannot recover overwritten bytes or prove byte-for-byte identity.
6. **Incremental ingestion.** Start with one exact November 30 append flow per feed. Keep stable names, independent SDP-managed checkpoints and nonoverlapping file selections. Disable overwrites and cleanup. In Phase 9 admit December 1, 2, 3 and 4 individually, validating each pair before the next.
7. **Schemas.** Add seven columns to each [Bronze schema](project_specifications.md#bronze--trades-and-quotes) for 20 trade columns and 21 quote columns. The common fields are `source_file_path`, `source_file_version`, `trading_date`, `ingestion_run_id`, `ingested_at`, `_rescued_data` and `_corrupt_record`.
8. **Runtime validation.** Test actual Auto Loader behavior with small isolated fixtures wherever practical before full November 30 ingestion. The project owner creates, configures and runs the production pipeline in the Databricks UI.

## Remaining acceptance checks

- **Phase 2** — Test parsing, rescue and corruption capture together, null handling, date isolation and replay on fixtures. Confirm manifest integration and run IDs. Document gaps. Verify both schemas, lineage, revision stability and timings on the authorized November 30 run.
- **Phase 3** — Reconcile 687,814,600 rows, ticker coverage, null counts, sample values and all diagnostics against the original revisions. Verify that an unchanged rerun adds zero rows.
- **Phase 9** — Verify each incremental date, earlier-date stability and controlled replacement using test revisions while keeping the originals unchanged.
