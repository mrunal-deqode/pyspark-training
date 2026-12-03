from pyspark.sql import SparkSession
from pyspark.sql.functions import when, col

spark = SparkSession.builder \
    .appName("Module9ParquetUpdate") \
    .getOrCreate()

try:
    source_path = "data/processed/module9_applications_before_update"
    output_path = "data/processed/module9_applications_after_update"

    df = spark.read.parquet(source_path)

    print("Before update:")
    df.filter(col("id") == 1).show(truncate=False)

    updated_df = df.withColumn(
        "status",
        when(col("id") == 1, "Selected").otherwise(col("status"))
    )

    updated_df.write \
        .mode("overwrite") \
        .partitionBy("status") \
        .parquet(output_path)

    result = spark.read.parquet(output_path)

    print("After update:")
    result.filter(col("id") == 1).show(truncate=False)

    print("Total records after update:", result.count())

finally:
    spark.stop()
