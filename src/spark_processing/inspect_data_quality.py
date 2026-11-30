from pyspark.sql.functions import (
    col,
    count,
    when,
    trim,
    lower
)

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def main():

    spark = create_spark_session()

    users_df, profiles_df, jobs_df, applications_df = (
        load_recruitment_data(spark)
    )

    datasets = {
        "users": users_df,
        "candidate_profiles": profiles_df,
        "jobs": jobs_df,
        "applications": applications_df
    }

    business_keys = {
        "applications": ["id"],
        "candidate_profiles": ["user_id"],
        "jobs": ["id"],
        "users": ["id"]
    }

    for name, df in datasets.items():

        print(f"\n========== {name.upper()} ==========")

        print("Total rows:", df.count())

        print("\nNull and empty values:")

        quality_expressions = [
            count(
                when(
                    col(column_name).isNull()
                    | (
                        trim(col(column_name).cast("string")) == ""
                    ),
                    1
                )
            ).alias(column_name)
            for column_name in df.columns
        ]

        df.select(*quality_expressions).show(truncate=False)

        print("Exact duplicate rows:",
              df.count() - df.dropDuplicates().count())

        if name in business_keys:

            key_columns = business_keys[name]

            duplicate_keys = (
                df.groupBy(*key_columns)
                .count()
                .filter(col("count") > 1)
            )

            print("Business-key duplicate groups:",
                  duplicate_keys.count())

            duplicate_keys.show(truncate=False)

    print("\n========== BUSINESS RULE VALIDATION ==========")

    print("\nInvalid job experience ranges:")

    invalid_experience_jobs = jobs_df.filter(
        col("min_experience_years") >
        col("max_experience_years")
    )

    print("Count:", invalid_experience_jobs.count())
    invalid_experience_jobs.show(truncate=False)

    print("\nInvalid salary ranges:")

    invalid_salary_jobs = jobs_df.filter(
        col("salary_min") > col("salary_max")
    )

    print("Count:", invalid_salary_jobs.count())
    invalid_salary_jobs.show(truncate=False)

    print("\nNegative application experience:")

    invalid_applications = applications_df.filter(
        col("years_of_experience") < 0
    )

    print("Count:", invalid_applications.count())
    invalid_applications.show(truncate=False)

    print("\nCandidate profiles with missing user references:")

    missing_users = profiles_df.join(
        users_df.select("id"),
        profiles_df.user_id == users_df.id,
        "left_anti"
    )

    print("Count:", missing_users.count())

    print("\nApplications with invalid candidate references:")

    missing_candidates = applications_df.join(
        profiles_df.select("user_id"),
        applications_df.candidate_id == profiles_df.user_id,
        "left_anti"
    )

    print("Count:", missing_candidates.count())

    print("\nApplications with invalid job references:")

    missing_jobs = applications_df.join(
        jobs_df.select("id"),
        applications_df.job_id == jobs_df.id,
        "left_anti"
    )

    print("Count:", missing_jobs.count())

    spark.stop()


if __name__ == "__main__":
    main()
