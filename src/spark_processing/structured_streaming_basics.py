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
        .appName("RecruitmentStructuredStreaming")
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

    input_path = "data/streaming/input"
    checkpoint_path = "data/streaming/checkpoint/basic"

    applications_stream = (
        spark.readStream
        .schema(schema)
        .option("header", True)
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss")
        .csv(input_path)
    )

    query = (
        applications_stream
        .select(
            "id",
            "candidate_id",
            "job_id",
            "status",
            "created_at",
        )
        .writeStream
        .format("console")
        .outputMode("append")
        .option("truncate", False)
        .option("checkpointLocation", checkpoint_path)
        .trigger(processingTime="5 seconds")
        .start()
    )

    print("Streaming query started. Waiting for incoming files...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
