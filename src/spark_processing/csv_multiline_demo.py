
from pathlib import Path

from src.spark_processing.session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV_FILE = str(
    PROJECT_ROOT / "data" / "test" / "multiline_applications.csv"
)


def main():
    spark = create_spark_session()

    try:
        for multiline in [False, True]:
            print(f"\n========== MULTILINE: {multiline} ==========")

            df = (
                spark.read
                .option("header", True)
                .option("multiLine", multiline)
                .option("inferSchema", True)
                .csv(CSV_FILE)
            )

            df.show(truncate=False)
            print("Record count:", df.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
