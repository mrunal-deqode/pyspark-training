
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    count,
    col,
    desc,
    udf,
    round as spark_round
)
from pyspark.sql.types import StringType

from src.spark_processing.deployment_utils import classify_experience


def main():

    # Create Spark session.
    # Master and resource settings will be supplied by spark-submit.
    spark = (
        SparkSession.builder
        .appName("RecruitmentDeploymentJob")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    try:
        # Resolve project root from this file's location.
        project_root = Path(__file__).resolve().parents[2]
        raw_data = project_root / "data" / "raw"

        applications_path = str(raw_data / "applications.csv")
        jobs_path = str(raw_data / "jobs.csv")

        # Read datasets.
        applications_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(applications_path)
        )

        jobs_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(jobs_path)
        )

        print("\n========== DATASET COUNTS ==========")
        print("Applications:", applications_df.count())
        print("Jobs:", jobs_df.count())

        # Recruitment summary by job type.
        joined_df = applications_df.join(
            jobs_df,
            applications_df.job_id == jobs_df.id,
            "left"
        )

        recruitment_summary = (
            joined_df
            .groupBy(jobs_df.job_type)
            .agg(
                count(applications_df.id).alias("total_applications"),
                spark_round(
                    avg(applications_df.years_of_experience), 2
                ).alias("average_experience")
            )
            .orderBy(desc("total_applications"))
        )

        print("\n========== RECRUITMENT SUMMARY ==========")
        recruitment_summary.show(truncate=False)

        # Register shared Python function as a Spark UDF.
        experience_udf = udf(
            classify_experience,
            StringType()
        )

        classified_df = applications_df.withColumn(
            "experience_level",
            experience_udf(col("years_of_experience"))
        )

        print("\n========== EXPERIENCE DISTRIBUTION ==========")

        (
            classified_df
            .groupBy("experience_level")
            .count()
            .orderBy("experience_level")
            .show()
        )

        print("\nDeployment job completed successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
