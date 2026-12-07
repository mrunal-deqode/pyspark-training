# Module 10 — Audit 5: Final Delivery

## Implementation
- Created an end-to-end Spark-submit pipeline.
- Integrated data-quality checks and configurable input paths.
- Added partitioned Parquet output writing.
- Added read-back validation for all three outputs.
- Created README with setup and execution instructions.

## Verified Results

| Output | Expected | Actual |
|---|---:|---:|
| Job type summary | 3 | 3 |
| Top 3 per job | 600 | 600 |
| Monthly running total | 25 | 25 |

- Enriched applications: 5,000.
- Distinct application IDs: 5,000.
- All output validations passed.

## Quality Gate
Tested with an empty `applications.csv`.

Result: Pipeline failed with `DATA QUALITY GATE FAILED` and identified the empty file.

Critical-column null validation also tested successfully.

## Storage
All three outputs use partitioned Parquet. Delta Lake was unavailable in the PySpark 4.2.1 environment.

## Code Validation
- Python compilation passed.
- Git whitespace check passed.
- Successful pipeline execution verified.

## Pending
Clean-clone execution and fresh dataset regeneration.

## Review
**Hardest part:** Preserving application counts across enrichment joins.

**Improvement:** Add production-grade orchestration and monitoring.
