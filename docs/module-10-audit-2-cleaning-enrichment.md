# Module 10 — Audit 2: Cleaning & Enrichment

## 1. Cleaning Strategy

The raw datasets were inspected before applying transformations.

No missing values or leading/trailing whitespace inconsistencies
were found in the inspected applications, candidate profiles, and
jobs datasets.

Cleaning decisions:

| Dataset | Column(s) | Decision | Domain Reason |
|---|---|---|---|
| Applications | status | Trim whitespace; preserve capitalization | Recruitment statuses use consistent existing labels |
| Candidate profiles | address, education, experience, skills | Trim whitespace | Remove accidental surrounding spaces without changing candidate information |
| Jobs | title, job_type, location, status | Trim whitespace; preserve capitalization | Preserve established job categories, locations, and status conventions |
| All three datasets | Numeric, Boolean, date and timestamp columns | Preserve explicit schema types | These fields were already correctly typed |

No null imputation or row deletion was required because all inspected
columns had zero null values.

## 2. Candidate Entity Deduplication

Candidate profiles use `user_id` as the business key because each
candidate should have one profile associated with their user account.

A deterministic window operation was implemented:

- Partition by `user_id`.
- Order by profile `id` ascending.
- Keep the first row using `row_number()`.

Results:

| Metric | Count |
|---|---:|
| Profiles before deduplication | 2,000 |
| Profiles after deduplication | 2,000 |
| Distinct candidate business keys | 2,000 |
| Duplicate `user_id` groups in source | 0 |

The current source dataset contains no duplicate candidate business
keys. The deduplication step therefore preserves all valid profiles.

## 3. Referential Integrity

Before enrichment, the following checks were performed:

| Validation | Invalid records |
|---|---:|
| Applications without matching candidates | 0 |
| Applications without matching jobs | 0 |
| Candidate profiles without matching users | 0 |

## 4. Enrichment Joins

The primary fact dataset is applications.

### Join 1: Applications and Jobs

- Join key: `applications.job_id = jobs.id`
- Join type: Left outer
- Reference dataset: Jobs
- Explicit broadcast: `F.broadcast(jobs_reference)`

### Join 2: Applications and Candidate Profiles

- Join key: `applications.candidate_id = profiles.user_id`
- Join type: Left outer
- Entity dataset: Deduplicated candidate profiles

### Row-count reconciliation

| Stage | Expected rows | Actual rows | Distinct application IDs |
|---|---:|---:|---:|
| Applications source | 5,000 | 5,000 | 5,000 |
| After jobs join | 5,000 | 5,000 | 5,000 |
| After candidate join | 5,000 | 5,000 | 5,000 |

Both joins preserved all application records without accidental
row multiplication.

## 5. Derived Metric

The enrichment pipeline calculates:

`experience_gap = years_of_experience - min_experience_years`

The result is rounded to two decimal places.

The `experience_match` classification is:

- `Meets Requirement`: experience gap is zero or positive.
- `Below Requirement`: experience gap is negative.
- `Unknown`: experience gap is null.

This compares the applicant's declared application experience
against the minimum experience required for the job.

## 6. Physical Execution Plan

The formatted physical plan confirmed:

- Applications-to-jobs: `BroadcastHashJoin LeftOuter BuildRight`
- Applications-to-candidates: `BroadcastHashJoin LeftOuter BuildRight`
- `BroadcastExchange` for both right-side datasets.
- Candidate deduplication uses a window operation partitioned by
  `user_id`, with an exchange and sort.

Jobs broadcasting was explicitly requested in the code.
Spark also selected broadcasting for the deduplicated candidate
profile dataset.

## 7. Files

- `src/spark_processing/module10_cleaning_enrichment.py`
- `docs/module-10-audit-2-cleaning-enrichment.md`

## 8. Validation Checklist

- [x] Cleaning decisions documented with domain reasoning
- [x] Null counts inspected
- [x] String whitespace inspected
- [x] Candidate profiles deduplicated on `user_id`
- [x] Referential integrity validated
- [x] Explicit broadcast join implemented
- [x] Physical plan confirms broadcast joins
- [x] Row counts reconciled after each join
- [x] Derived experience metric calculated
