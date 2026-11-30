from src.spark_processing.session import create_spark_session

from pyspark.sql.functions import expr

from pyspark.sql.functions import regexp_replace

from pyspark.sql.window import Window
from pyspark.sql.functions import row_number
from pyspark.sql.functions import col, sum
from pyspark.sql.functions import when
from pyspark.sql.functions import trim, initcap, upper, lower
from pyspark.sql.functions import trim, col, when
from pyspark.sql.functions import count
from pyspark.sql.functions import to_date, date_format

from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

import time

from pyspark.sql.functions import (
    when,
    col,
    count
)


def main():
    spark = create_spark_session()

    try:
        messy_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv("data/test/cleaning/messy_applications.csv")
        )

        print("\n========== ORIGINAL DATA ==========")
        print("Total records:", messy_df.count())
        messy_df.printSchema()
        messy_df.show(10, truncate=False)

        print("\n========== NULL COUNTS ==========")

        for column_name in messy_df.columns:
            null_count = (
                messy_df
                .select(
                    sum(col(column_name).isNull().cast("int")).alias("nulls")
                )
                .first()["nulls"]
            )
            print(f"{column_name}: {null_count}")

        print("\n========== NULL HANDLING: DROP ==========")

        # Drop rows containing a null in any column.
        drop_all_df = messy_df.na.drop()

        # Drop rows only when status is null.
        drop_status_df = messy_df.na.drop(
            subset=["status"]
        )

        print("Original records:", messy_df.count())
        print("After dropping any-null rows:", drop_all_df.count())
        print("After dropping null-status rows:", drop_status_df.count())

        # Drop rows only if at least 2 columns are non-null.
        drop_thresh_df = messy_df.na.drop(thresh=6)

        print("After applying thresh=6:", drop_thresh_df.count())

        print("\n========== NULL HANDLING: FILL ==========")

        # Fill missing status with an explicit placeholder.
        fill_status_df = messy_df.na.fill({
            "status": "Unknown"
        })

        # Fill missing experience with a numeric placeholder.
        # Currently the column is StringType.
        fill_experience_df = messy_df.na.fill({
            "years_of_experience": "Unknown"
        })

        print("Original null status records:")
        messy_df.filter(col("status").isNull()).show(truncate=False)

        print("After filling status:")
        fill_status_df.filter(
            col("status") == "Unknown"
        ).show(truncate=False)

        print("After filling experience:")
        fill_experience_df.filter(
            col("years_of_experience") == "Unknown"
        ).show(truncate=False)

        print("Original row count:", messy_df.count())
        print("After filling row count:", fill_status_df.count())

        print("\n========== NULL HANDLING: FLAG ==========")

        flagged_df = messy_df.withColumn(
            "experience_missing",
            when(col("years_of_experience").isNull(), True)
            .otherwise(False)
        ).withColumn(
            "status_missing",
            when(col("status").isNull(), True)
            .otherwise(False)
        )

        flagged_df.select(
            "id",
            "years_of_experience",
            "experience_missing",
            "status",
            "status_missing"
        ).filter(
            col("experience_missing") | col("status_missing")
        ).show(truncate=False)

        print("Records with missing experience:",
              flagged_df.filter(col("experience_missing")).count())

        print("Records with missing status:",
              flagged_df.filter(col("status_missing")).count())

        print("Total records after flagging:", flagged_df.count())

        print("\n========== DEDUPLICATION ==========")

        exact_dedup_df = messy_df.dropDuplicates()

        id_dedup_df = messy_df.dropDuplicates(["id"])

        print("Original records:", messy_df.count())
        print("After exact deduplication:", exact_dedup_df.count())
        print("After ID-based deduplication:", id_dedup_df.count())

        print("\nDuplicate application IDs:")

        messy_df.groupBy("id").agg(
            count("*").alias("occurrences")
        ).filter(
            col("occurrences") > 1
        ).show(truncate=False)

        print("\nRecords with ID 4838 before deduplication:")
        messy_df.filter(col("id") == 4838).show(truncate=False)

        print("\nRecords with ID 4838 after ID-based deduplication:")
        id_dedup_df.filter(col("id") == 4838).show(truncate=False)

        print("\n========== DETERMINISTIC DEDUPLICATION ==========")

        priority_df = messy_df.withColumn(
            "status_priority",
            when(col("status") == "Selected", 1)
            .otherwise(2)
        )

        dedup_window = (
            Window
            .partitionBy("id")
            .orderBy(col("status_priority").asc())
        )

        ranked_df = priority_df.withColumn(
            "row_num",
            row_number().over(dedup_window)
        )

        deterministic_df = (
            ranked_df
            .filter(col("row_num") == 1)
            .drop("status_priority", "row_num")
        )

        print("Records after deterministic deduplication:",
              deterministic_df.count())

        print("ID 4838 after deterministic deduplication:")
        deterministic_df.filter(
            col("id") == 4838
        ).show(truncate=False)

        print("\n========== CONDITIONAL TRANSFORMATIONS ==========")

        # Convert valid numeric strings into DoubleType.
        experience_df = messy_df.withColumn(
            "experience_numeric",
            expr("try_cast(trim(years_of_experience) AS DOUBLE)")
        )

        # Categorize experience using built-in Spark expressions.
        categorized_df = experience_df.withColumn(
            "experience_category",
            when(col("experience_numeric").isNull(), "Unknown / Invalid")
            .when(col("experience_numeric") < 0, "Invalid")
            .when(col("experience_numeric") < 2, "Fresher")
            .when(col("experience_numeric") < 5, "Junior")
            .when(col("experience_numeric") < 8, "Mid-Level")
            .otherwise("Senior")
        )

        categorized_df.select(
            "id",
            "years_of_experience",
            "experience_numeric",
            "experience_category"
        ).show(20, truncate=False)

        print("\nExperience category counts:")
        categorized_df.groupBy("experience_category").count().orderBy(
            "experience_category"
        ).show(truncate=False)

        print("\n========== STRING CLEANING ==========")

        cleaned_status_df = messy_df.withColumn(
            "status_trimmed",
            trim(col("status"))
        ).withColumn(
            "status_normalized",
            initcap(trim(col("status")))
        )

        print("Original and normalized statuses:")

        cleaned_status_df.select(
            "id",
            "status",
            "status_trimmed",
            "status_normalized"
        ).show(20, truncate=False)

        print("\nDistinct normalized statuses:")

        cleaned_status_df.select(
            "status_normalized"
        ).distinct().orderBy(
            "status_normalized"
        ).show(truncate=False)

        print("\n========== REGEX STRING CLEANING ==========")

        regex_cleaned_df = messy_df.withColumn(
            "status_regex_cleaned",
            regexp_replace(
                trim(col("status")),
                r"\s+",
                " "
            )
        )

        whitespace_test_df = spark.createDataFrame(
            [
                ("Applied    ",),
                ("Interview     Scheduled",),
                ("  Under   Review  ",),
                ("Shortlisted",)
            ],
            ["status"]
        )

        print("\nWhitespace normalization test:")

        whitespace_test_df.withColumn(
            "cleaned_status",
            regexp_replace(
                trim(col("status")),
                r"\s+",
                " "
            )
        ).show(truncate=False)
        regex_cleaned_df.select(
            "id",
            "status",
            "status_regex_cleaned"
        ).show(20, truncate=False)

        print("\n========== DATE TRANSFORMATIONS ==========")

        date_transformed_df = messy_df.withColumn(
            "application_date",
            to_date(col("created_at"))
        ).withColumn(
            "application_month",
            date_format(col("created_at"), "yyyy-MM")
        ).withColumn(
            "application_year",
            date_format(col("created_at"), "yyyy")
        )

        date_transformed_df.select(
            "id",
            "created_at",
            "application_date",
            "application_month",
            "application_year"
        ).show(15, truncate=False)

        print("\nDistinct application months:")

        date_transformed_df.select(
            "application_month"
        ).distinct().orderBy(
            "application_month"
        ).show(truncate=False)

        print("\n========== USER DEFINED FUNCTION (UDF) ==========")

        def categorize_experience_udf(experience):
            if experience is None:
                return "Unknown / Invalid"

            if experience < 0:
                return "Invalid"
            elif experience < 2:
                return "Fresher"
            elif experience < 5:
                return "Junior"
            elif experience < 8:
                return "Mid-Level"
            else:
                return "Senior"

        experience_udf = udf(
            categorize_experience_udf,
            StringType()
        )

        udf_result_df = categorized_df.withColumn(
            "experience_category_udf",
            experience_udf(col("experience_numeric"))
        )

        udf_result_df.select(
            "id",
            "experience_numeric",
            "experience_category",
            "experience_category_udf"
        ).show(20, truncate=False)

        print("\n========== UDF CORRECTNESS CHECK ==========")

        mismatch_count = udf_result_df.filter(
            col("experience_category") != col("experience_category_udf")
        ).count()

        print(f"Mismatch records: {mismatch_count}")

        print("\n========== BENCHMARK DATA PREPARATION ==========")

        benchmark_df = experience_df.select(
            "experience_numeric"
        ).crossJoin(
            spark.range(1000).select("id")
        )

        print("Benchmark record count:", benchmark_df.count())

        # Built-in Spark expression
        benchmark_builtin_df = benchmark_df.withColumn(
            "category",
            when(col("experience_numeric").isNull(), "Unknown / Invalid")
            .when(col("experience_numeric") < 0, "Invalid")
            .when(col("experience_numeric") < 2, "Fresher")
            .when(col("experience_numeric") < 5, "Junior")
            .when(col("experience_numeric") < 8, "Mid-Level")
            .otherwise("Senior")
        )

        # Python UDF
        benchmark_udf_df = benchmark_df.withColumn(
            "category",
            experience_udf(col("experience_numeric"))
        )

        print("\n========== BUILT-IN BENCHMARK ==========")

        start_time = time.perf_counter()

        builtin_result = benchmark_builtin_df.groupBy(
            "category"
        ).count().collect()

        builtin_time = time.perf_counter() - start_time

        print("Built-in result:", builtin_result)
        print(f"Built-in execution time: {builtin_time:.4f} seconds")

        print("\n========== UDF BENCHMARK ==========")

        start_time = time.perf_counter()

        udf_benchmark_result = benchmark_udf_df.groupBy(
            "category"
        ).count().collect()

        udf_time = time.perf_counter() - start_time

        print("UDF result:", udf_benchmark_result)
        print(f"UDF execution time: {udf_time:.4f} seconds")

        print("\n========== PERFORMANCE COMPARISON ==========")

        print(f"Built-in: {builtin_time:.4f} seconds")
        print(f"UDF:      {udf_time:.4f} seconds")

        print("\n========== BUILT-IN EXECUTION PLAN ==========")
        benchmark_builtin_df.explain("formatted")

        print("\n========== PYTHON UDF EXECUTION PLAN ==========")
        benchmark_udf_df.explain("formatted")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
