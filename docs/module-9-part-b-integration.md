# Module 9 — Part B: Integration

## 1. Parquet Update

- Source: `data/processed/applications_parquet`
- Output: `data/processed/module9_applications`
- Partitioned by `status`.
- Records: 5,000.
- Preserved a before-update snapshot.
- Updated application ID 1 from `Shortlisted` to `Selected`.
- Records after update: 5,000.

Delta Lake was unavailable for the current PySpark version, so the PDF's Parquet fallback was used. The preserved snapshot demonstrates the earlier state; this is not native Delta time travel.

## 2. PostgreSQL JDBC

- Database: `pyspark_training`
- Source table: `recruitment_applications`
- Destination table: `recruitment_application_summary`
- JDBC driver: PostgreSQL 42.7.5
- Source records read: 5
- Records written: 5
- Transformation: Added `experience_level` (Junior, Mid-Level, Senior).

JDBC read, transformation, and write completed successfully.

## 3. Airflow DAG Sketch

Extract PostgreSQL data
    -> Validate source data
    -> Run PySpark transformations
    -> Write processed output
    -> Verify output

Each task depends on the successful completion of its previous task.

## 4. Idempotency

The JDBC output uses overwrite mode instead of append mode. Re-running the job replaces the destination data rather than duplicating records.

## 5. Completion

- [x] Partitioned Parquet output created.
- [x] Update operation completed.
- [x] Earlier state preserved and verified.
- [x] PostgreSQL JDBC read completed.
- [x] Data transformation completed.
- [x] PostgreSQL JDBC write verified.
- [x] Airflow DAG dependencies documented.
- [x] Rerun strategy documented.
