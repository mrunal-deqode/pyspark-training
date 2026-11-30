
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
TEST_FILE = str(PROJECT_ROOT / "data" / "test" / "applications_malformed.csv")


def main():
    spark = create_spark_session()

    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("candidate_id", IntegerType(), True),
        StructField("job_id", IntegerType(), True),
        StructField("years_of_experience", DoubleType(), True),
        StructField("status", StringType(), True),
    ])

    schema_with_corrupt_record = StructType([
        StructField("id", IntegerType(), True),
        StructField("candidate_id", IntegerType(), True),
        StructField("job_id", IntegerType(), True),
        StructField("years_of_experience", DoubleType(), True),
        StructField("status", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ])

    try:
        # Compare CSV parsing modes.
        for mode in ["PERMISSIVE", "DROPMALFORMED", "FAILFAST"]:
            print(f"\n========== MODE: {mode} ==========")

            try:
                df = (
                    spark.read
                    .option("header", True)
                    .option("mode", mode)
                    .schema(schema)
                    .csv(TEST_FILE)
                )

                rows = df.collect()

                print("Actual parsed record count:", len(rows))

                for row in rows:
                    print(row)

            except Exception as error:
                print("Error detected:", type(error).__name__)
                print(str(error)[:500])

        # Capture malformed records separately, only once.
        print("\n========== CORRUPT RECORD CAPTURE ==========")

        corrupt_df = (
            spark.read
            .option("header", True)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
            .schema(schema_with_corrupt_record)
            .csv(TEST_FILE)
        )

        corrupt_df.cache()

        try:
            rows = corrupt_df.collect()

            for row in rows:
                print(row)

            malformed_count = (
                corrupt_df
                .filter(corrupt_df["_corrupt_record"].isNotNull())
                .count()
            )

            print("Malformed records:", malformed_count)

        finally:
            corrupt_df.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
