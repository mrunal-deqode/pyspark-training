# Module 10 — Audit 5: Final Delivery

## Implementation
- Created an end-to-end Spark-submit pipeline.
- Integrated data-quality checks and configurable input paths.
- Added partitioned Parquet output writing.
- Added read-back validation for all three outputs.
- Documented setup, execution, pipeline stages, outputs, and performance observations in README.md.

## Verified Results

| Output | Expected | Actual |
|---|---:|---:|
| Job type summary | 3 | 3 |
| Top 3 per job | 600 | 600 |
| Monthly running total | 25 | 25 |

- Source applications: 5,000.
- Enriched applications: 5,000.
- Distinct application IDs: 5,000.
- Final monthly cumulative total: 5,000.
- All three output validations passed.

## Quality Gate
- Tested with an empty applications.csv.
- Pipeline failed with DATA QUALITY GATE FAILED and identified the empty file.
- Critical-column null validation also tested successfully.
- Quality validation occurs before enrichment and output generation.

## Storage
- All three outputs use partitioned Parquet.
- Delta Lake was unavailable in the PySpark 4.2.1 environment; Parquet was used as the fallback.
- Original raw CSV files remain separate from processed outputs.

## Clean-Clone Validation
- Cloned the repository into a separate directory.
- Regenerated datasets successfully using the project generator.
- Created a fresh Python virtual environment.
- Installed dependencies using requirements.txt.
- Executed the complete pipeline using spark-submit.
- Verified all three Parquet outputs through read-back validation.
- Pipeline completed successfully with Spark exit code 0.

## Code Validation
- Python compilation passed.
- Git whitespace check passed.
- Full pipeline execution passed in the original project and clean clone.

## Review
**Hardest part:** Preserving application counts across enrichment joins while deduplicating candidate profiles and validating the results.

**Improvement:** Add production-grade orchestration and monitoring for scheduled execution, failure alerts, and data-quality reporting.
