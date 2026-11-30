
from pathlib import Path

from src.spark_processing.session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV_FILE = str(PROJECT_ROOT / "data" / "raw" / "applications.csv")


def main():
    spark = create_spark_session()

    try:
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(CSV_FILE)
        )

        print("Original record count:", df.count())
        print("Original partitions:", df.rdd.getNumPartitions())

        # Repartition into 4 partitions
        print("\n========== REPARTITION(4) ==========")

        repartitioned_df = df.repartition(4)

        print("Partitions:", repartitioned_df.rdd.getNumPartitions())
        print("Records:", repartitioned_df.count())

        # Coalesce into 2 partitions
        print("\n========== COALESCE(2) ==========")

        coalesced_df = repartitioned_df.coalesce(2)

        print("Partitions:", coalesced_df.rdd.getNumPartitions())
        print("Records:", coalesced_df.count())

        # Write outputs to separate scratch directories
        output_root = PROJECT_ROOT / "data" / "test" / "partition_control"

        repartition_path = str(output_root / "repartitioned")
        coalesce_path = str(output_root / "coalesced")

        print("\n========== WRITING OUTPUTS ==========")

        repartitioned_df.write.mode("errorifexists").parquet(
            repartition_path
        )

        coalesced_df.write.mode("errorifexists").parquet(
            coalesce_path
        )

        print("Repartitioned output:", repartition_path)
        print("Coalesced output:", coalesce_path)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
