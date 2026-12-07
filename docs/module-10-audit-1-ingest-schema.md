# Module 10 — Audit 1: Ingest & Schema

## 1. Explicit Schemas

Created `src/spark_processing/data_schemas.py` containing reusable
StructType definitions for:

- Users
- Candidate profiles
- Jobs
- Applications

Updated `src/spark_processing/data_loader.py` to use these schemas.
No schema inference is used in the shared loader.

## 2. Dataset Validation

| Dataset | Records | Nulls | Exact duplicates | Duplicate IDs |
|---|---:|---:|---:|---:|
| Users | 2,005 | 0 | 0 | 0 |
| Candidate profiles | 2,000 | 0 | 0 | 0 |
| Jobs | 200 | 0 | 0 | 0 |
| Applications | 5,000 | 0 | 0 | 0 |

All four datasets loaded successfully with their expected record counts.

## 3. Format Consistency

Checked categorical values and leading/trailing whitespace.

Whitespace inconsistencies: 0 in all six inspected columns:

- users.role
- jobs.job_type
- jobs.status
- applications.status
- jobs.location
- candidate_profiles.skills

Existing capitalization conventions were preserved.

## 4. CSV vs Parquet Storage

| Dataset | CSV | Parquet |
|---|---:|---:|
| Applications | 296 KB | 72 KB |
| Candidate profiles | 232 KB | 76 KB |
| Jobs | 24 KB | 24 KB |
| Users | 120 KB | 48 KB |
| Total | 672 KB | 224 KB |

Parquet used approximately 66.7% less storage in this measurement.

Note: Sizes are rounded directory measurements. Parquet uses Snappy
compression. This is an observed storage comparison, not a controlled
performance benchmark.

## 5. Storage Strategy

Original CSV files remain unchanged in `data/raw/`.

Parquet copies are generated under `data/processed/raw_parquet/`.
The `data/processed/` directory is ignored by Git.

The final pipeline must regenerate processed outputs from raw data.

## 6. Files Changed

- `src/spark_processing/data_schemas.py`
- `src/spark_processing/data_loader.py`

## 7. Validation Result

- [x] Explicit schemas
- [x] Expected record counts
- [x] Null counts measured
- [x] Duplicate counts measured
- [x] Format inconsistencies checked
- [x] Parquet conversion verified
- [x] Storage measurements recorded
