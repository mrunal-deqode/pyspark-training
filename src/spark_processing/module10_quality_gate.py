
from pyspark.sql import functions as F
from pathlib import Path


REQUIRED_INPUT_FILES = (
    "users.csv",
    "candidate_profiles.csv",
    "jobs.csv",
    "applications.csv",
)


def validate_input_files(raw_data_dir):
    """
    Verify that all required input CSV files exist
    and are not empty.
    """
    raw_data_dir = Path(raw_data_dir)
    errors = []

    for filename in REQUIRED_INPUT_FILES:
        file_path = raw_data_dir / filename

        if not file_path.exists():
            errors.append(f"Missing input file: {filename}")
        elif not file_path.is_file():
            errors.append(f"Input path is not a file: {filename}")
        elif file_path.stat().st_size == 0:
            errors.append(f"Input file is empty: {filename}")

    if errors:
        message = "\n".join(errors)
        raise ValueError(f"DATA QUALITY GATE FAILED:\n{message}")

    print("DATA QUALITY GATE: All required input files exist and are non-empty.")


CRITICAL_COLUMNS = {
    "users": ["id", "role"],
    "candidate_profiles": ["id", "user_id"],
    "jobs": ["id"],
    "applications": ["id", "candidate_id", "job_id"],
}


def validate_dataframe_quality(datasets):
    """
    Reject empty datasets and null or blank critical values.
    The permitted null rate for critical columns is 0%.
    """
    errors = []

    for dataset_name, required_columns in CRITICAL_COLUMNS.items():
        df = datasets[dataset_name]

        if df.limit(1).count() == 0:
            errors.append(f"{dataset_name}: dataset contains no records")
            continue

        expressions = []

        for column_name in required_columns:
            invalid_value = F.col(column_name).isNull()

            if dict(df.dtypes)[column_name] == "string":
                invalid_value = (
                    invalid_value |
                    (F.trim(F.col(column_name)) == "")
                )

            expressions.append(
                F.sum(F.when(invalid_value, 1).otherwise(0))
                .alias(column_name)
            )

        null_counts = df.agg(*expressions).first().asDict()

        for column_name, null_count in null_counts.items():
            if null_count > 0:
                errors.append(
                    f"{dataset_name}.{column_name}: "
                    f"{null_count} invalid values found "
                    f"(permitted: 0)"
                )

    if errors:
        raise ValueError(
            "DATA QUALITY GATE FAILED:\n" + "\n".join(errors)
        )

    print(
        "DATA QUALITY GATE: All datasets contain records "
        "and critical columns have no null or blank values."
    )
