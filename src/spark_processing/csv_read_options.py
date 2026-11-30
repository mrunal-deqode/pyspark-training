
from pathlib import Path

from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    DoubleType,
    StringType,
)

from src.spark_processing.session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV_FILE = str(PROJECT_ROOT / "data" / "raw" / "applications.csv")


def main():
    spark = create_spark_session()

    explicit_schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("candidate_id", IntegerType(), True),
        StructField("job_id", IntegerType(), True),
        StructField("years_of_experience", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("is_active", StringType(), True),
        StructField("created_at", StringType(), True),
    ])

    try:
        # Experiment 1: Header enabled, schema inferred
        print("\n========== HEADER + INFER SCHEMA ==========")

        inferred_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(CSV_FILE)
        )

        inferred_df.printSchema()
        print("Columns:", inferred_df.columns)
        print("Count:", inferred_df.count())

        # Experiment 2: Header enabled, explicit schema
        print("\n========== HEADER + EXPLICIT SCHEMA ==========")

        explicit_df = (
            spark.read
            .option("header", True)
            .schema(explicit_schema)
            .csv(CSV_FILE)
        )

        explicit_df.printSchema()
        print("Columns:", explicit_df.columns)
        print("Count:", explicit_df.count())

        # Experiment 3: Header disabled
        print("\n========== HEADER DISABLED ==========")

        no_header_df = (
            spark.read
            .option("header", False)
            .option("inferSchema", True)
            .csv(CSV_FILE)
        )

        no_header_df.printSchema()
        no_header_df.show(3, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
