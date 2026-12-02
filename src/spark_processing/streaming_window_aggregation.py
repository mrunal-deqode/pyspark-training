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
        .appName("RecruitmentWindowedAggregation")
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
        .csv("data/streaming/input")
    )

    windowed_counts = (
        applications_stream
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
        .outputMode("update")
        .option("truncate", False)
        .option(
            "checkpointLocation",
            "data/streaming/checkpoint/window_aggregation"
        )
        .trigger(availableNow=True)
        .start()
    )

    print("Windowed aggregation started.")
    query.awaitTermination()

    spark.stop()


if __name__ == "__main__":
    main()
