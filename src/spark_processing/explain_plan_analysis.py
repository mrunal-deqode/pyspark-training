
from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def main():
    spark = create_spark_session()

    users_df, profiles_df, jobs_df, applications_df = (
        load_recruitment_data(spark)
    )

    # Pipeline 1: Applications grouped by job
    print("\n========== PIPELINE 1: APPLICATIONS BY JOB ==========")

    applications_by_job = (
        applications_df
        .groupBy("job_id")
        .count()
    )

    applications_by_job.explain()

    # Pipeline 2: Applications joined with jobs
    print("\n========== PIPELINE 2: APPLICATIONS WITH JOBS ==========")

    applications_with_jobs = (
        applications_df
        .join(
            jobs_df,
            applications_df.job_id == jobs_df.id,
            "inner"
        )
        .select(
            applications_df["id"].alias("application_id"),
            applications_df["job_id"],
            jobs_df["title"],
            jobs_df["location"],
            applications_df["status"].alias("application_status")
        )
    )

    applications_with_jobs.explain()

    # Pipeline 3: Candidate application aggregation
    print("\n========== PIPELINE 3: CANDIDATE APPLICATION COUNTS ==========")

    candidate_application_counts = (
        applications_df
        .groupBy("candidate_id")
        .count()
        .filter("count >= 2")
    )

    candidate_application_counts.explain()

    spark.stop()


if __name__ == "__main__":
    main()
