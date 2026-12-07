# Recruitment Analytics — PySpark Training Project

A practical PySpark project built around synthetic recruitment data. The project explores data processing, Spark execution, performance tuning, structured streaming, deployment, integration, and end-to-end analytics.

## Technology Stack

- Python 3.10+
- Apache Spark / PySpark 4.2.1
- Java 17+
- Faker 40.63.0
- CSV, JSON, and Parquet
- PostgreSQL and Docker for deployment/integration exercises

## Project Structure

```text
pyspark-training/
├── data/
│   ├── raw/
│   ├── processed/
│   └── streaming/
├── docs/
├── src/
│   ├── data_generation/
│   └── spark_processing/
├── requirements.txt
└── README.md
```

## Environment Setup

Install Java 17 or a compatible supported Java version.

Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

Dependencies:

- pyspark==4.2.1
- Faker==40.63.0

## Dataset Generation

Generate the synthetic recruitment datasets:

```bash
python -m src.data_generation.generator
```

The generator uses a fixed random seed (42) to support reproducibility.

It generates:

| Dataset            | Records |
| ------------------ | ------: |
| Users              |   2,005 |
| Candidate profiles |   2,000 |
| Jobs               |     200 |
| Applications       |   5,000 |

The generator writes CSV datasets and `applications.json` under `data/raw/`.

**Important:** Dataset generation overwrites the existing generated raw files. Preserve any data you need before running it.

## Module 10 — Checkpoint and Final Delivery

Module 10 consolidates the previous learning into one end-to-end recruitment analytics pipeline.

### Run the pipeline

From the project root, with the virtual environment activated:

```bash
PYTHONPATH="$PWD" spark-submit \
  --master local[*] \
  src/spark_processing/module10_pipeline.py \
  --input-dir data/raw \
  --output-dir data/processed/module10
```

The pipeline also supports custom input and output directories through `--input-dir` and `--output-dir`.

### Pipeline stages

1. **Ingestion:** Load users, candidate profiles, jobs, and applications using explicit Spark schemas.
2. **Quality validation:** Check required files, empty datasets, and critical null or blank values.
3. **Cleaning:** Trim string fields while preserving capitalization.
4. **Entity deduplication:** Deduplicate candidate profiles using `user_id` as the business key.
5. **Enrichment:** Join applications with jobs and candidate profiles. The jobs reference is explicitly broadcast.
6. **Reconciliation:** Validate application row counts and distinct application IDs after each join.
7. **Derived metrics:** Calculate experience gap and experience requirement match.
8. **Business aggregations:** Generate the grouped summary, top-three ranking, and monthly running total.
9. **Storage:** Write partitioned Parquet outputs.
10. **Read-back validation:** Read each output and verify its expected row count.

### Business outputs

| Output                  | Description                                     | Expected rows | Partition column   |
| ----------------------- | ----------------------------------------------- | ------------: | ------------------ |
| `job_type_summary`      | Applications and experience summary by job type |             3 | `job_type`         |
| `top_three_per_job`     | Three highest-experience applications per job   |           600 | `job_type`         |
| `monthly_running_total` | Monthly application counts and cumulative total |            25 | `application_year` |

The top-three ranking uses `row_number()` partitioned by `job_id`, ordered by years of experience descending and application ID ascending.

The monthly running total uses an ordered window with an explicit unbounded-preceding-to-current-row frame.

### Verified results

- Source applications: 5,000.
- Enriched applications: 5,000.
- Distinct application IDs after enrichment: 5,000.
- Job-type summary: 3 rows, reconciling to 5,000 applications.
- Top-three ranking: exactly 3 applications for each of 200 jobs, giving 600 rows.
- Monthly running total: 25 months, final cumulative total 5,000.
- All three Parquet outputs passed read-back row-count validation.

### Data quality gate

The pipeline fails with a `ValueError` when:

- A required CSV file is missing, empty, or not a file.
- A dataset contains no records.
- A critical column contains null values.
- A critical string column contains blank or whitespace-only values.

Critical columns:

| Dataset            | Required columns               |
| ------------------ | ------------------------------ |
| Users              | `id`, `role`                   |
| Candidate profiles | `id`, `user_id`                |
| Jobs               | `id`                           |
| Applications       | `id`, `candidate_id`, `job_id` |

The permitted invalid-value rate for these critical columns is 0%.

A full `spark-submit` test with an empty `applications.csv` successfully triggered the quality gate and stopped the pipeline before dataset ingestion.

### Storage decision

Partitioned Parquet is used for Module 10. Native Delta Lake was not available in the PySpark 4.2.1 environment used for this project, so Parquet is the documented fallback. The original raw CSV files remain separate from processed outputs.

### Performance observations

The following measurements were observed during local experiments. They are single-run measurements on a small local environment, not universal performance guarantees.

| Experiment                           |   Before |                                    After | Observation                          |
| ------------------------------------ | -------: | ---------------------------------------: | ------------------------------------ |
| Enriched-data caching                | 12.016 s | 5.421 s total, including materialization | Approximately 54.9% lower total time |
| Salting a skewed 100,000-row dataset | 1.7298 s |                                 1.2286 s | Approximately 28.98% faster          |
| Broadcast join                       | 1.1355 s |                                 0.5343 s | Approximately 52.94% faster          |

The skew experiment used a hot key containing 80% of the records. Salting improved partition distribution, although it did not produce perfectly balanced partitions.

## Documentation

Detailed module documentation and experiment results are available in `docs/`:

- `project_charter.md`
- `dataset_schema.md`
- `module-5-part-a-cleaning-decisions.md`
- `module-5-part-b-window-functions.md`
- `module-6-part-a-explain-plan-analysis.md`
- `module-6-part-b-catalyst.md`
- `module-7-performance-tuning.md`
- `module-8-structured-streaming.md`
- `module-9-part-a-deployment.md`
- `module-9-part-b-integration.md`
- `module-10-audit-1-ingest-schema.md`
- `module-10-audit-2-cleaning-enrichment.md`
- `module-10-audit-3-business-aggregations.md`
- `module-10-audit-4-performance-analysis.md`
- `module-10-audit-5-final-delivery.md`

## Reproducibility

For a clean-clone validation:

1. Clone the repository.
2. Set up Java and the Python virtual environment.
3. Install dependencies from `requirements.txt`.
4. Generate datasets using `python -m src.data_generation.generator`.
5. Run the Module 10 `spark-submit` command.
6. Verify that all three outputs pass read-back validation.

This clean-clone workflow has been executed successfully, including fresh dataset generation, dependency installation, and the complete Module 10 pipeline.

Generated processed data and temporary outputs should not be committed to Git.

## Module 10 Review

**Hardest part:** Ensuring that enrichment joins preserve the application fact count while deduplicating candidate profiles and validating the results.

**One improvement:** Introduce a production-grade orchestration and monitoring layer for scheduled execution, failure alerts, and data-quality reporting.
