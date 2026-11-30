
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    LongType,
    StringType,
    BooleanType,
    TimestampType,
    DateType,
    DoubleType
)

from pyspark.sql.functions import (
    count,
    avg,
    max as spark_max,
    round as spark_round,
    desc,
    asc
)

from src.spark_processing.session import create_spark_session


APPLICATIONS_PATH = "data/raw/applications.csv"
JOBS_PATH = "data/raw/jobs.csv"


def main():
    spark = create_spark_session()

    try:
        # 1. Define explicit schemas
        applications_schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("candidate_id", IntegerType(), True),
            StructField("job_id", IntegerType(), True),
            StructField("years_of_experience", DoubleType(), True),
            StructField("status", StringType(), True),
            StructField("is_active", BooleanType(), True),
            StructField("created_at", TimestampType(), True),
        ])

        jobs_schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("title", StringType(), True),
            StructField("job_type", StringType(), True),
            StructField("location", StringType(), True),
            StructField("min_experience_years", IntegerType(), True),
            StructField("max_experience_years", IntegerType(), True),
            StructField("salary_min", LongType(), True),
            StructField("salary_max", LongType(), True),
            StructField("status", StringType(), True),
            StructField("is_active", BooleanType(), True),
            StructField("created_by", IntegerType(), True),
            StructField("created_at", TimestampType(), True),
            StructField("deadline", DateType(), True),
        ])

        # 2. Load datasets
        applications_df = (
            spark.read
            .option("header", True)
            .schema(applications_schema)
            .csv(APPLICATIONS_PATH)
        )

        jobs_df = (
            spark.read
            .option("header", True)
            .schema(jobs_schema)
            .csv(JOBS_PATH)
        )

        print("\n========== DATASET COUNTS ==========")
        print("Applications:", applications_df.count())
        print("Jobs:", jobs_df.count())

        # 3. Register temporary SQL views
        applications_df.createOrReplaceTempView("applications")
        jobs_df.createOrReplaceTempView("jobs")

        print("\n========== REGISTERED TEMPORARY VIEWS ==========")

        for table in spark.catalog.listTables():
            print(
                f"Name: {table.name}, "
                f"Type: {table.tableType}, "
                f"Temporary: {table.isTemporary}"
            )

        # 4. Recruitment aggregation using Spark SQL
        print("\n========== RECRUITMENT SUMMARY USING SQL ==========")

        sql_summary = spark.sql("""
            SELECT
                j.job_type,
                COUNT(a.id) AS total_applications,
                ROUND(AVG(a.years_of_experience), 2)
                    AS average_experience,
                ROUND(MAX(a.years_of_experience), 2)
                    AS maximum_experience
            FROM applications a
            LEFT JOIN jobs j
                ON a.job_id = j.id
            GROUP BY j.job_type
            ORDER BY
                total_applications DESC,
                j.job_type ASC
        """)

        sql_summary.show(truncate=False)

        # 4.1 SQL result can be used as a DataFrame
        print("\n========== SQL RESULT AS DATAFRAME ==========")

        sql_filtered_summary = (
            sql_summary
            .filter(sql_summary.total_applications >= 1700)
            .select(
                "job_type",
                "total_applications",
                "average_experience"
            )
        )

        sql_filtered_summary.show(truncate=False)

        # 4.2 Register SQL result as another temporary view
        sql_summary.createOrReplaceTempView("recruitment_summary")

        print("\n========== QUERYING SQL RESULT VIEW ==========")

        top_job_types = spark.sql("""
            SELECT job_type, total_applications
            FROM recruitment_summary
            WHERE total_applications >= 1700
            ORDER BY total_applications DESC
        """)

        top_job_types.show(truncate=False)

        # 4.3 Explore temporary views through Spark Catalog
        print("\n========== SPARK CATALOG EXPLORATION ==========")

        print("Applications view exists:",
              spark.catalog.tableExists("applications"))

        print("Jobs view exists:",
              spark.catalog.tableExists("jobs"))

        print("Recruitment summary view exists:",
              spark.catalog.tableExists("recruitment_summary"))

        # 4.4 SQL join for application-level details
        print("\n========== APPLICATION DETAILS USING SQL JOIN ==========")

        application_details = spark.sql("""
            SELECT
                a.id AS application_id,
                a.candidate_id,
                a.status AS application_status,
                a.years_of_experience,
                j.title AS job_title,
                j.job_type,
                j.location
            FROM applications a
            LEFT JOIN jobs j
                ON a.job_id = j.id
            ORDER BY a.id
            LIMIT 10
        """)

        application_details.show(truncate=False)

        print("Application detail rows:",
              application_details.count())

        # 5. Equivalent aggregation using DataFrame API
        print("\n========== RECRUITMENT SUMMARY USING DATAFRAME API ==========")

        joined_df = applications_df.join(
            jobs_df,
            applications_df.job_id == jobs_df.id,
            "left"
        )

        dataframe_summary = (
            joined_df
            .groupBy(jobs_df.job_type)
            .agg(
                count(applications_df.id).alias("total_applications"),
                spark_round(
                    avg(applications_df.years_of_experience), 2
                ).alias("average_experience"),
                spark_round(
                    spark_max(applications_df.years_of_experience), 2
                ).alias("maximum_experience")
            )
            .orderBy(
                desc("total_applications"),
                asc("job_type")
            )
        )

        dataframe_summary.show(truncate=False)

        # 6. Compare results
        print("\n========== SQL VS DATAFRAME RESULT COMPARISON ==========")

        sql_rows = sql_summary.collect()
        dataframe_rows = dataframe_summary.collect()

        print("SQL result count:", len(sql_rows))
        print("DataFrame result count:", len(dataframe_rows))
        print("Results identical:", sql_rows == dataframe_rows)

        # 7. Inspect SQL execution plan
        print("\n========== SQL PHYSICAL EXECUTION PLAN ==========")
        sql_summary.explain(mode="formatted")

        # 8. Inspect DataFrame execution plan
        print("\n========== DATAFRAME PHYSICAL EXECUTION PLAN ==========")
        dataframe_summary.explain(mode="formatted")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
