
from pathlib import Path

from pyspark.sql import Row

from src.spark_processing.session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_ROOT = PROJECT_ROOT / "data" / "test" / "write_modes"


def main():
    spark = create_spark_session()

    try:
        first_batch = spark.createDataFrame([
            Row(id=1, status="Applied"),
            Row(id=2, status="Selected"),
        ])

        second_batch = spark.createDataFrame([
            Row(id=3, status="Rejected"),
        ])

        OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)

        # OVERWRITE
        print("\n========== OVERWRITE ==========")

        overwrite_path = str(OUTPUT_ROOT / "overwrite")

        first_batch.write.mode("overwrite").option(
            "header", True
        ).csv(overwrite_path)

        second_batch.write.mode("overwrite").option(
            "header", True
        ).csv(overwrite_path)

        overwrite_df = spark.read.option(
            "header", True
        ).option("inferSchema", True).csv(overwrite_path)

        print("Rows after overwrite:")
        overwrite_df.show()

        # APPEND
        print("\n========== APPEND ==========")

        append_path = str(OUTPUT_ROOT / "append")

        first_batch.write.mode("overwrite").option(
            "header", True
        ).csv(append_path)

        second_batch.write.mode("append").option(
            "header", True
        ).csv(append_path)

        append_df = spark.read.option(
            "header", True
        ).option("inferSchema", True).csv(append_path)

        print("Rows after append:")
        append_df.orderBy("id").show()

        # ERROR IF EXISTS
        print("\n========== ERROR IF EXISTS ==========")

        error_path = str(OUTPUT_ROOT / "error_if_exists")

        first_batch.write.mode("overwrite").option(
            "header", True
        ).csv(error_path)

        try:
            second_batch.write.mode("errorifexists").option(
                "header", True
            ).csv(error_path)
        except Exception as error:
            print("Expected error:", type(error).__name__)

        # IGNORE
        print("\n========== IGNORE ==========")

        ignore_path = str(OUTPUT_ROOT / "ignore")

        first_batch.write.mode("overwrite").option(
            "header", True
        ).csv(ignore_path)

        second_batch.write.mode("ignore").option(
            "header", True
        ).csv(ignore_path)

        ignore_df = spark.read.option(
            "header", True
        ).option("inferSchema", True).csv(ignore_path)

        print("Rows after ignore:")
        ignore_df.orderBy("id").show()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
