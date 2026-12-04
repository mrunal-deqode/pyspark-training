# Module 10 — Audit 3: Business Aggregations

## 1. Overview

Implemented three business aggregation outputs using the enriched
applications dataset.

Source dataset: 5,000 enriched applications.

Implementation:

- `src/spark_processing/module10_business_aggregations.py`
- `src/spark_processing/module10_cleaning_enrichment.py`

## 2. Grouped Business Summary

Grouped applications by job type using `groupBy()`.

Metrics:

- Total applications
- Average applicant experience
- Applications meeting the minimum job experience requirement

Results:

| Job Type | Applications | Average Experience | Meets Requirement |
|---|---:|---:|---:|
| Full-time | 1,732 | 5.92 | 1,377 |
| Internship | 1,728 | 5.97 | 1,352 |
| Contract | 1,540 | 6.02 | 1,208 |
| Total | 5,000 | | 3,937 |

Validation:

- Grouped total: 5,000
- Source total: 5,000
- Direct Full-time count: 1,732
- Grouped Full-time count: 1,732

The grouped summary reconciles with the source dataset.

## 3. Top 3 Applications Per Job

Used `row_number()` with a window partitioned by `job_id`.

Ordering:

1. `years_of_experience` descending
2. `application_id` ascending

Filtered to `application_rank <= 3`.

Validation:

| Metric | Result |
|---|---:|
| Jobs represented | 200 |
| Minimum selected per job | 3 |
| Maximum selected per job | 3 |
| Total selected applications | 600 |

Manual spot check for Job ID 1:

| Rank | Application ID | Experience |
|---:|---:|---:|
| 1 | 2078 | 11.8 |
| 2 | 1650 | 11.6 |
| 3 | 2447 | 11.5 |

The independently sorted source subset returned the same three
applications in the same order.

## 4. Monthly Running Total

Grouped applications by month using `application_created_at`.

Calculated cumulative applications using an ordered window with
an explicit frame:

- `Window.unboundedPreceding`
- `Window.currentRow`

Selected results:

| Month | Monthly Applications | Running Total |
|---|---:|---:|
| 2024-01 | 140 | 140 |
| 2024-02 | 197 | 337 |
| 2024-03 | 204 | 541 |
| 2024-04 | 128 | 669 |
| 2025-12 | 52 | 4,976 |
| 2026-01 | 24 | 5,000 |

Manual validation:

- January 2024: 140 = 140.
- February 2024: 140 + 197 = 337.

Final running total: 5,000.

Source application count: 5,000.

## 5. Historical Dataset Comparison

Module 5 notes recorded:

- 20 months, January 2024 through August 2025.
- Cumulative applications through August 2025: 4,201.

Module 10 current raw dataset:

- 25 months, January 2024 through January 2026.
- Cumulative applications through August 2025: 4,201.
- Final cumulative applications: 5,000.

The current dataset contains 799 additional applications dated
after August 2025. The current raw dataset and its measured output
are used as the source of truth for Module 10.

## 6. Performance Observation

Spark warned that the global running-total window moves data into
a single partition because no partition key is defined.

This is expected for a global cumulative calculation.

The window operates on 25 monthly aggregate rows rather than the
full 5,000 application records. The single-partition operation is
therefore documented as an intentional trade-off for this dataset.

## 7. Validation Checklist

- [x] Grouped summary using groupBy
- [x] Grouped totals reconcile with source
- [x] Ranked output uses row_number per job
- [x] Exactly three applications per job
- [x] Running total uses ordered window
- [x] Explicit window frame
- [x] Manual grouped summary spot check
- [x] Manual Top 3 spot check
- [x] Manual running-total spot check
- [x] All three outputs reconcile with source
