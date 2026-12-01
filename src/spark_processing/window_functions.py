from pyspark.sql import Window
from pyspark.sql.functions import (
    col,
    row_number,
    rank,
    dense_rank,
    sum,
    date_format,
    count,
    avg,
    lag,
    round as spark_round,
    when,
    desc,
    min,
    max,
    count
)

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def main():

    spark = create_spark_session()

    users_df, profiles_df, jobs_df, applications_df = (
        load_recruitment_data(spark)
    )

    print("\n========== APPLICATION DATA ==========")

    applications_df.select(
        "id",
        "candidate_id",
        "job_id",
        "years_of_experience",
        "status"
    ).show(10, truncate=False)

    print("\n========== WINDOW FUNCTION ==========")

    job_window = (
        Window
        .partitionBy("job_id")
        .orderBy(col("years_of_experience").desc())
    )

    ranked_df = applications_df.withColumn(
        "experience_rank",
        row_number().over(job_window)
    )

    ranked_df.select(
        "id",
        "candidate_id",
        "job_id",
        "years_of_experience",
        "experience_rank"
    ).orderBy(
        "job_id",
        "experience_rank"
    ).show(20, truncate=False)

    print("\n========== RANKING COMPARISON ==========")

    comparison_df = (
        applications_df
        .filter(col("job_id") == 1)
        .withColumn(
            "row_number",
            row_number().over(job_window)
        )
        .withColumn(
            "rank",
            rank().over(job_window)
        )
        .withColumn(
            "dense_rank",
            dense_rank().over(job_window)
        )
    )

    comparison_df.select(
        "id",
        "candidate_id",
        "job_id",
        "years_of_experience",
        "row_number",
        "rank",
        "dense_rank"
    ).show(30, truncate=False)

    print("\n========== MONTHLY APPLICATIONS ==========")

    monthly_df = (
        applications_df
        .withColumn(
            "application_month",
            date_format(col("created_at"), "yyyy-MM")
        )
        .groupBy("application_month")
        .agg(
            count("*").alias("monthly_applications")
        )
        .orderBy("application_month")
    )

    print("\nMonthly application counts:")
    monthly_df.show(truncate=False)

    print("\n========== RUNNING TOTAL ==========")

    running_window = (
        Window
        .orderBy("application_month")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow
        )
    )

    running_total_df = monthly_df.withColumn(
        "running_total",
        sum("monthly_applications").over(running_window)
    )

    running_total_df.show(truncate=False)

    print("\n========== THREE-MONTH MOVING AVERAGE ==========")

    moving_window = (
        Window
        .orderBy("application_month")
        .rowsBetween(-2, Window.currentRow)
    )

    moving_average_df = running_total_df.withColumn(
        "moving_average",
        avg("monthly_applications").over(moving_window)
    )

    moving_average_df.select(
        "application_month",
        "monthly_applications",
        "moving_average"
    ).show(20, truncate=False)

    print("\n========== MONTH-OVER-MONTH ANALYSIS ==========")

    previous_month_window = (
        Window
        .orderBy("application_month")
    )

    comparison_df = (
        monthly_df
        .withColumn(
            "previous_month_applications",
            lag("monthly_applications", 1).over(
                previous_month_window
            )
        )
        .withColumn(
            "application_change",
            col("monthly_applications")
            - col("previous_month_applications")
        )
        .withColumn(
            "growth_percentage",
            when(
                col("previous_month_applications").isNotNull()
                & (col("previous_month_applications") != 0),
                spark_round(
                    (
                        col("application_change")
                        / col("previous_month_applications")
                    ) * 100,
                    2
                )
            )
        )
    )

    comparison_df.show(20, truncate=False)

    print("\n========== TOP 3 CANDIDATES PER JOB ==========")

    candidate_window = (
        Window
        .partitionBy("job_id")
        .orderBy(
            col("years_of_experience").desc(),
            col("id").asc()
        )
    )

    top_candidates_df = (
        applications_df
        .withColumn(
            "candidate_rank",
            row_number().over(candidate_window)
        )
        .filter(col("candidate_rank") <= 3)
    )

    top_candidates_df.select(
        "job_id",
        "id",
        "candidate_id",
        "years_of_experience",
        "candidate_rank"
    ).orderBy(
        "job_id",
        "candidate_rank"
    ).show(30, truncate=False)

    print("\n========== TOP 3 VALIDATION ==========")

    top_count_df = (
        top_candidates_df
        .groupBy("job_id")
        .count()
    )

    print("Jobs represented:", top_count_df.count())

    print(
        "Jobs with more than 3 candidates:",
        top_count_df.filter(col("count") > 3).count()
    )

    print(
        "Maximum candidates per job:",
        top_count_df.agg({"count": "max"}).first()[0]
    )

    print("\n========== EXACTLY THREE CANDIDATES VALIDATION ==========")

    validation_df = top_count_df.agg(
        min("count").alias("minimum_candidates"),
        max("count").alias("maximum_candidates"),
        count("*").alias("jobs_with_candidates")
    )

    validation_df.show()

    print("Total selected applications:", top_candidates_df.count())

    print(
        "Jobs with fewer than 3 candidates:",
        top_count_df.filter(col("count") < 3).count()
    )

    spark.stop()


if __name__ == "__main__":
    main()
