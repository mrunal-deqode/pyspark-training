
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.spark_processing.session import create_spark_session
from src.spark_processing.module10_cleaning_enrichment import (
    build_enriched_applications,
)


def build_business_aggregations(enriched):
    # ---------------------------------------------------------
    # 1. GROUPED SUMMARY: Applications by job type
    # ---------------------------------------------------------
    print("\n========== 1. GROUPED BUSINESS SUMMARY ==========")

    job_type_summary = (
        enriched
        .groupBy("job_type")
        .agg(
            F.count("application_id").alias("total_applications"),
            F.round(
                F.avg("years_of_experience"), 2
            ).alias("average_experience"),
            F.sum(
                F.when(
                    F.col("experience_match") == "Meets Requirement",
                    1
                ).otherwise(0)
            ).alias("meeting_experience_requirement"),
        )
        .orderBy(F.desc("total_applications"))
    )

    job_type_summary.show(truncate=False)

    summary_total = (
        job_type_summary
        .agg(F.sum("total_applications"))
        .first()[0]
    )

    source_total = enriched.count()

    print("Summary application total:", summary_total)
    print("Source application total:", source_total)

    if summary_total != source_total:
        raise ValueError("Grouped summary does not reconcile with source")

    # ---------------------------------------------------------
    # 2. TOP 3 APPLICATIONS PER JOB
    # ---------------------------------------------------------
    print("\n========== 2. TOP 3 APPLICATIONS PER JOB ==========")

    ranking_window = (
        Window
        .partitionBy("job_id")
        .orderBy(
            F.col("years_of_experience").desc(),
            F.col("application_id").asc()
        )
    )

    top_three_per_job = (
        enriched
        .withColumn(
            "application_rank",
            F.row_number().over(ranking_window)
        )
        .filter(F.col("application_rank") <= 3)
    )

    top_three_per_job.select(
        "job_id",
        "job_title",
        "application_id",
        "candidate_id",
        "years_of_experience",
        "application_rank",
    ).orderBy(
        "job_id",
        "application_rank"
    ).show(30, truncate=False)

    ranking_validation = (
        top_three_per_job
        .groupBy("job_id")
        .agg(F.count("*").alias("selected_count"))
    )

    jobs_represented = ranking_validation.count()
    minimum_selected = ranking_validation.agg(
        F.min("selected_count")
    ).first()[0]
    maximum_selected = ranking_validation.agg(
        F.max("selected_count")
    ).first()[0]
    selected_total = top_three_per_job.count()

    print("\nTop 3 validation:")
    print("Jobs represented:", jobs_represented)
    print("Minimum selected per job:", minimum_selected)
    print("Maximum selected per job:", maximum_selected)
    print("Total selected applications:", selected_total)

    if (
        jobs_represented != 200
        or minimum_selected != 3
        or maximum_selected != 3
        or selected_total != 600
    ):
        raise ValueError("Top 3 per job validation failed")

    # ---------------------------------------------------------
    # 3. MONTHLY RUNNING TOTAL
    # ---------------------------------------------------------
    print("\n========== 3. MONTHLY RUNNING TOTAL ==========")

    monthly_applications = (
        enriched
        .withColumn(
            "application_month",
            F.date_format(
                F.col("application_created_at"),
                "yyyy-MM"
            )
        )
        .groupBy("application_month")
        .agg(
            F.count("*").alias("monthly_applications")
        )
    )

    running_window = (
        Window
        .orderBy("application_month")
        .rowsBetween(
            Window.unboundedPreceding,
            Window.currentRow
        )
    )

    monthly_running_total = (
        monthly_applications
        .withColumn(
            "running_total",
            F.sum("monthly_applications").over(running_window)
        )
        .orderBy("application_month")
    )

    monthly_running_total.show(30, truncate=False)

    # ---------------------------------------------------------
    # MANUAL SPOT CHECK: First two months
    # ---------------------------------------------------------
    print("\n========== RUNNING TOTAL MANUAL VALIDATION ==========")

    first_two_months = (
        monthly_running_total
        .orderBy("application_month")
        .limit(2)
        .collect()
    )

    if len(first_two_months) == 2:
        first_month = first_two_months[0]
        second_month = first_two_months[1]

        expected_first_total = first_month["monthly_applications"]
        expected_second_total = (
            first_month["monthly_applications"]
            + second_month["monthly_applications"]
        )

        print(
            first_month["application_month"],
            "expected running total:",
            expected_first_total,
            "| actual:",
            first_month["running_total"],
        )

        print(
            second_month["application_month"],
            "expected running total:",
            expected_second_total,
            "| actual:",
            second_month["running_total"],
        )

        if first_month["running_total"] != expected_first_total:
            raise ValueError("First month running total is incorrect")

        if second_month["running_total"] != expected_second_total:
            raise ValueError("Second month running total is incorrect")

    monthly_total = (
        monthly_running_total
        .agg(F.max("running_total"))
        .first()[0]
    )

    print("\nFinal running total:", monthly_total)
    print("Source application total:", source_total)

    if monthly_total != source_total:
        raise ValueError("Monthly running total does not reconcile")

    return (
        job_type_summary,
        top_three_per_job,
        monthly_running_total,
    )


def main():
    spark = create_spark_session()

    try:
        enriched = build_enriched_applications(spark)

        build_business_aggregations(enriched)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
