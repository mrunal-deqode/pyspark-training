from pathlib import Path

from src.data_generation.config import RAW_DATA_DIR

from src.spark_processing.data_schemas import (
    USERS_SCHEMA,
    CANDIDATE_PROFILES_SCHEMA,
    JOBS_SCHEMA,
    APPLICATIONS_SCHEMA,
)


def load_recruitment_data(spark, raw_data_dir=RAW_DATA_DIR):
    """Load recruitment CSV datasets using explicit schemas."""

    raw_data_dir = Path(raw_data_dir)

    users_df = (
        spark.read
        .schema(USERS_SCHEMA)
        .option("header", True)
        .csv(str(raw_data_dir / "users.csv"))
    )

    profiles_df = (
        spark.read
        .schema(CANDIDATE_PROFILES_SCHEMA)
        .option("header", True)
        .csv(str(raw_data_dir / "candidate_profiles.csv"))
    )

    jobs_df = (
        spark.read
        .schema(JOBS_SCHEMA)
        .option("header", True)
        .csv(str(raw_data_dir / "jobs.csv"))
    )

    applications_df = (
        spark.read
        .schema(APPLICATIONS_SCHEMA)
        .option("header", True)
        .csv(str(raw_data_dir / "applications.csv"))
    )

    return users_df, profiles_df, jobs_df, applications_df
