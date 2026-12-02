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
        .appName("RecruitmentDefaultTriggerDemo")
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
        .csv("data/streaming/default_trigger/input")
    )

    query = (
        applications_stream
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option(
            "checkpointLocation",
            "data/streaming/default_trigger/checkpoint"
        )
        .start()
    )

    print("Default-trigger streaming started.")
    print("Spark will process available data as quickly as possible.")
    print("Press Ctrl+C to stop.")

    query.awaitTermination()


if __name__ == "__main__":
    main()
