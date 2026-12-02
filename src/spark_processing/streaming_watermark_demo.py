from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType,
    BooleanType,
    TimestampType,
)
from pyspark.sql.functions import window, count


def main():
    spark = (
        SparkSession.builder
        .appName("RecruitmentWatermarkDemo")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("candidate_id", IntegerType(), True),
        StructField("job_id", IntegerType(), True),
        StructField("years_of_experience", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("is_active", BooleanType(), True),
        StructField("created_at", TimestampType(), True),
    ])

    applications_stream = (
        spark.readStream
        .schema(schema)
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv("data/streaming/watermark_test/input")
    )

    windowed_counts = (
        applications_stream
        .withWatermark("created_at", "2 minutes")
        .groupBy(
            window("created_at", "1 minute"),
            "job_id",
        )
        .agg(count("*").alias("application_count"))
        .select(
            "window.start",
            "window.end",
            "job_id",
            "application_count",
        )
    )

    query = (
        windowed_counts
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option(
            "checkpointLocation",
            "data/streaming/watermark_test/checkpoint"
        )
        .trigger(availableNow=True)
        .start()
    )

    print("Watermark streaming query started.")
    query.awaitTermination()

    print("\n========== STREAMING QUERY PROGRESS ==========")

    for progress in query.recentProgress:
        print(f"\nBatch ID: {progress['batchId']}")
        print(f"Input Rows: {progress['numInputRows']}")

        event_time = progress.get("eventTime", {})
        print(f"Watermark: {event_time.get('watermark', 'N/A')}")

        for operator in progress.get("stateOperators", []):
            print(
                f"Rows Dropped By Watermark: "
                f"{operator.get('numRowsDroppedByWatermark', 'N/A')}"
            )
            print(f"Rows Updated: {operator.get('numRowsUpdated', 'N/A')}")

    print("================================================")

    spark.stop()


if __name__ == "__main__":
    main()
