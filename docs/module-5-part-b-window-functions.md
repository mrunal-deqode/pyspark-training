# Module 5 — Part B: Window Functions & Advanced Aggregations

## 1. Window Specification

Used Window.partitionBy() and Window.orderBy() to divide records into groups and order records within each group.

Recruitment example:

- Partition: job_id
- Ordering: years_of_experience descending

## 2. Ranking Functions

Implemented and compared:

- row_number(): Unique sequential number for every row.
- rank(): Tied records share rank; subsequent ranks have gaps.
- dense_rank(): Tied records share rank; subsequent ranks have no gaps.

Tested using Job ID 1, where tied experience values demonstrated the differences.

## 3. Running Total

Aggregated applications by month and calculated cumulative applications using:

Window.unboundedPreceding and Window.currentRow.

Actual results:

- January 2024: 140 applications
- February 2024: 337 cumulative applications
- March 2024: 541 cumulative applications
- August 2025: 4,201 cumulative applications

Total monthly records: 20.

## 4. Three-Month Moving Average

Used rowsBetween(-2, Window.currentRow) with avg().

First three results:

- January 2024: 140.00
- February 2024: 168.50
- March 2024: 180.33

Used avg() instead of dividing by 3 manually, so partial initial windows use their actual row count.

## 5. Month-over-Month Analysis

Implemented lag() to retrieve the previous month's application count.

Calculated:

- Previous month's applications
- Application count difference
- Growth percentage

Examples:

- February 2024: +40.71%
- April 2024: -37.25%
- August 2025: +99.48%

## 6. Recruitment Analytics: Top 3 Candidates Per Job

Used row_number() partitioned by job_id and ordered by:

1. years_of_experience descending
2. application id ascending

Filtered candidate_rank <= 3.

Validation results:

- Total jobs: 200
- Jobs with exactly 3 candidates: 200
- Jobs with fewer than 3 candidates: 0
- Jobs with more than 3 candidates: 0
- Total selected applications: 600

## 7. Performance Observation

Global monthly windows produced Spark warnings about moving data into a single partition.

This was expected because the cumulative calculation spans all months. The monthly aggregate contained only 20 rows, so this was acceptable for this exercise.

## 8. Final Conclusion

Part B demonstrated ranking, cumulative aggregation, moving averages, previous-period comparisons and top-N-per-group recruitment analytics.

All validation checks passed.
