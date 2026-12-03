import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when


spark = SparkSession.builder \
    .appName("Module9PostgreSQLJDBC") \
    .getOrCreate()

JDBC_URL = "jdbc:postgresql://localhost:5432/pyspark_training"
JDBC_DRIVER = "org.postgresql.Driver"

DB_PROPERTIES = {
    "user": "pyspark_user",
    "password": os.environ["PG_JDBC_PASSWORD"],
    "driver": JDBC_DRIVER
}

try:
    # Read source table from PostgreSQL
    applications_df = spark.read.jdbc(
        url=JDBC_URL,
        table="recruitment_applications",
        properties=DB_PROPERTIES
    )

    print("Source records:")
    applications_df.show()

    # Transform the data
    transformed_df = applications_df.withColumn(
        "experience_level",
        when(col("years_of_experience") < 2, "Junior")
        .when(col("years_of_experience") < 5, "Mid-Level")
        .otherwise("Senior")
    )

    print("Transformed records:")
    transformed_df.show()

    # Write transformed data to a different PostgreSQL table
    transformed_df.write.jdbc(
        url=JDBC_URL,
        table="recruitment_application_summary",
        mode="overwrite",
        properties=DB_PROPERTIES
    )

    print("JDBC write completed successfully.")

finally:
    spark.stop()
