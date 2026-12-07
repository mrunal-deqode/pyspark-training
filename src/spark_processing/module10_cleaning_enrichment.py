
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data

from src.data_generation.config import RAW_DATA_DIR
from src.spark_processing.module10_quality_gate import (
    validate_input_files,
    validate_dataframe_quality,
)


def clean_string_columns(df):
    """Trim whitespace while preserving existing capitalization."""
    for column_name, data_type in df.dtypes:
        if data_type == "string":
            df = df.withColumn(
                column_name,
                F.trim(F.col(column_name))
            )
    return df


def validate_join(df, expected_count, expected_distinct_ids, stage):
    """Ensure joins do not lose or multiply application records."""
    actual_count = df.count()
    actual_distinct_ids = df.select("application_id").distinct().count()

    print(f"\n========== {stage} VALIDATION ==========")
    print("Expected rows:", expected_count)
    print("Actual rows:", actual_count)
    print("Expected distinct application IDs:", expected_distinct_ids)
    print("Actual distinct application IDs:", actual_distinct_ids)

    if actual_count != expected_count:
        raise ValueError(f"{stage}: row count changed unexpectedly")

    if actual_distinct_ids != expected_distinct_ids:
        raise ValueError(f"{stage}: application IDs were lost or multiplied")


def build_enriched_applications(spark, raw_data_dir=None):

    input_dir = RAW_DATA_DIR if raw_data_dir is None else raw_data_dir

    # 1. Validate input files before Spark ingestion.
    validate_input_files(input_dir)

    # 2. Load datasets using explicit schemas.
    users_df, profiles_df, jobs_df, applications_df = (
        load_recruitment_data(spark, input_dir)
    )

    # 3. Validate loaded DataFrames before transformations.
    validate_dataframe_quality({
        "users": users_df,
        "candidate_profiles": profiles_df,
        "jobs": jobs_df,
        "applications": applications_df,
    })

    # 1. Clean string fields without changing capitalization.
    applications_df = clean_string_columns(applications_df)
    profiles_df = clean_string_columns(profiles_df)
    jobs_df = clean_string_columns(jobs_df)

    # 2. Preserve the application fact dataset.
    applications = applications_df.select(
        F.col("id").alias("application_id"),
        "candidate_id",
        "job_id",
        "years_of_experience",
        F.col("status").alias("application_status"),
        F.col("is_active").alias("application_is_active"),
        F.col("created_at").alias("application_created_at"),
    )

    expected_count = applications.count()
    expected_distinct_ids = (
        applications.select("application_id").distinct().count()
    )

    print("Source application rows:", expected_count)

    # 3. Deduplicate candidate profiles using the business key user_id.
    profile_window = (
        Window
        .partitionBy("user_id")
        .orderBy(F.col("id").asc())
    )

    profiles_deduplicated = (
        profiles_df
        .withColumn(
            "_profile_rank",
            F.row_number().over(profile_window)
        )
        .filter(F.col("_profile_rank") == 1)
        .drop("_profile_rank")
    )

    print("\n========== ENTITY DEDUPLICATION ==========")
    print("Profiles before deduplication:", profiles_df.count())
    print("Profiles after deduplication:", profiles_deduplicated.count())
    print(
        "Distinct candidate business keys:",
        profiles_deduplicated.select("user_id").distinct().count()
    )

    # 4. Prepare the job reference dataset.
    jobs_reference = jobs_df.select(
        F.col("id").alias("reference_job_id"),
        F.col("title").alias("job_title"),
        F.col("job_type"),
        F.col("location").alias("job_location"),
        F.col("min_experience_years"),
        F.col("max_experience_years"),
    )

    # 5. Explicit broadcast join: applications -> jobs.
    applications_with_jobs = applications.join(
        F.broadcast(jobs_reference),
        applications.job_id == jobs_reference.reference_job_id,
        "left"
    ).drop("reference_job_id")

    validate_join(
        applications_with_jobs,
        expected_count,
        expected_distinct_ids,
        "APPLICATIONS + JOBS"
    )

    # 6. Entity join: enriched applications -> candidate profiles.
    candidate_reference = profiles_deduplicated.select(
        F.col("user_id").alias("profile_user_id"),
        F.col("id").alias("profile_id"),
        F.col("address").alias("candidate_address"),
        F.col("education").alias("candidate_education"),
        F.col("experience").alias("candidate_profile_experience"),
        F.col("skills").alias("candidate_skills"),
    )

    enriched = applications_with_jobs.join(
        candidate_reference,
        applications_with_jobs.candidate_id
        == candidate_reference.profile_user_id,
        "left"
    ).drop("profile_user_id")

    validate_join(
        enriched,
        expected_count,
        expected_distinct_ids,
        "APPLICATIONS + JOBS + CANDIDATES"
    )

    # 7. Derive experience gap and requirement match.
    enriched = (
        enriched
        .withColumn(
            "experience_gap",
            F.round(
                F.col("years_of_experience")
                - F.col("min_experience_years"),
                2
            )
        )
        .withColumn(
            "experience_match",
            F.when(
                F.col("experience_gap").isNull(),
                "Unknown"
            )
            .when(
                F.col("experience_gap") >= 0,
                "Meets Requirement"
            )
            .otherwise("Below Requirement")
        )
    )

    print("\n========== ENRICHED DATA ==========")
    print("Final rows:", enriched.count())
    enriched.printSchema()

    enriched.select(
        "application_id",
        "candidate_id",
        "job_id",
        "job_title",
        "years_of_experience",
        "min_experience_years",
        "experience_gap",
        "experience_match",
        "candidate_education",
        "candidate_skills",
    ).show(10, truncate=False)

    print("\n========== PHYSICAL EXECUTION PLAN ==========")
    enriched.explain(mode="formatted")
    return enriched


def main():
    spark = create_spark_session()

    try:
        build_enriched_applications(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
