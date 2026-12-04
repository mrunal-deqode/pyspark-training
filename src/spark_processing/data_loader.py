from src.data_generation.config import RAW_DATA_DIR

from src.spark_processing.data_schemas import (
    USERS_SCHEMA,
    CANDIDATE_PROFILES_SCHEMA,
    JOBS_SCHEMA,
    APPLICATIONS_SCHEMA,
)


def load_recruitment_data(spark):
    """Load all recruitment CSV datasets using explicit schemas."""

    users_df = (
        spark.read
        .schema(USERS_SCHEMA)
        .option("header", True)
        .csv(str(RAW_DATA_DIR / "users.csv"))
    )

    profiles_df = (
        spark.read
        .schema(CANDIDATE_PROFILES_SCHEMA)
        .option("header", True)
        .csv(str(RAW_DATA_DIR / "candidate_profiles.csv"))
    )

    jobs_df = (
        spark.read
        .schema(JOBS_SCHEMA)
        .option("header", True)
        .csv(str(RAW_DATA_DIR / "jobs.csv"))
    )

    applications_df = (
        spark.read
        .schema(APPLICATIONS_SCHEMA)
        .option("header", True)
        .csv(str(RAW_DATA_DIR / "applications.csv"))
    )

    return users_df, profiles_df, jobs_df, applications_df
