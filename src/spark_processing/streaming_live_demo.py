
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


def main():
    spark = (
        SparkSession.builder
        .appName("RecruitmentLiveStreamingDemo")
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
        .csv("data/streaming/live_demo/input")
    )

    query = (
        applications_stream
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option(
            "checkpointLocation",
            "data/streaming/live_demo/checkpoint"
        )
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("Live streaming started. Waiting for incoming CSV files...")
    print("Press Ctrl+C to stop the streaming application.")

    query.awaitTermination()

    spark.stop()


if __name__ == "__main__":
    main()
