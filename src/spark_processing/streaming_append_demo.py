from pyspark.sql import SparkSession
from pyspark.sql.functions import window, count
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType,
    BooleanType,
    TimestampType,
)


def main():
    spark = (
        SparkSession.builder
        .appName("RecruitmentAppendStreamingDemo")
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
        .csv("data/streaming/append_demo/input")
    )

    windowed_counts = (
        applications_stream
        .withWatermark("created_at", "2 minutes")
        .groupBy(
            window("created_at", "1 minute"),
            "job_id"
        )
        .agg(
            count("*").alias("application_count")
        )
        .select(
            "window.start",
            "window.end",
            "job_id",
            "application_count"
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
            "data/streaming/append_demo/checkpoint"
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("Append-mode streaming started.")
    print("Watermark delay: 2 minutes.")
    print("Waiting for incoming application CSV files...")
    print("Press Ctrl+C to stop.")

    query.awaitTermination()


if __name__ == "__main__":
    main()
