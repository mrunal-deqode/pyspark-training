import statistics
import time
from pathlib import Path

from src.spark_processing.session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DATA_DIR = PROJECT_ROOT / "data" / "raw"


def main():
    spark = create_spark_session()

    try:
        csv_path = str(RAW_DATA_DIR / "applications.csv")
        json_path = str(RAW_DATA_DIR / "applications.json")

        # Read applications from CSV
        csv_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(csv_path)
        )

        # Read applications from newline-delimited JSON
        json_df = (
            spark.read
            .option("multiLine", False)
            .option("inferSchema", True)
            .json(json_path)
        )

        print("\n========== CSV DATA ==========")
        print("CSV record count:", csv_df.count())
        print("CSV schema:")
        csv_df.printSchema()

        print("\n========== JSON DATA ==========")
        print("JSON record count:", json_df.count())
        print("JSON schema:")
        json_df.printSchema()

        print("\n========== CSV SAMPLE ==========")
        csv_df.show(5, truncate=False)

        print("\n========== JSON SAMPLE ==========")
        json_df.show(5, truncate=False)

        print("\n========== FORMAT COMPARISON ==========")
        print("CSV columns:", csv_df.columns)
        print("JSON columns:", json_df.columns)
        print("Same column names:", set(csv_df.columns) == set(json_df.columns))

        # Convert CSV DataFrame to Parquet
        parquet_path = str(
            PROJECT_ROOT / "data" / "processed" / "applications_parquet"
        )

        print("\n========== WRITE PARQUET ==========")

        if Path(parquet_path).exists():
            print("Parquet dataset already exists. Skipping write.")
        else:
            csv_df.write.mode("errorifexists").parquet(parquet_path)
            print("Parquet dataset created:", parquet_path)

        # Read existing or newly created Parquet dataset
        parquet_df = spark.read.parquet(parquet_path)

        print("\n========== PARQUET DATA ==========")
        print("Parquet record count:", parquet_df.count())

        print("Parquet schema:")
        parquet_df.printSchema()

        print("\n========== PARQUET SAMPLE ==========")
        parquet_df.show(5, truncate=False)

        # Benchmark CSV vs Parquet aggregation
        print("\n========== CSV VS PARQUET PERFORMANCE ==========")

        # Warm up both formats; exclude these runs from measurements
        csv_df.groupBy("status").count().collect()
        parquet_df.groupBy("status").count().collect()

        csv_times = []
        parquet_times = []

        csv_result = None
        parquet_result = None

        for iteration in range(5):
            start = time.perf_counter()
            csv_result = sorted(
                (row["status"], row["count"])
                for row in csv_df.groupBy("status").count().collect()
            )
            csv_times.append(time.perf_counter() - start)

            start = time.perf_counter()
            parquet_result = sorted(
                (row["status"], row["count"])
                for row in parquet_df.groupBy("status").count().collect()
            )
            parquet_times.append(time.perf_counter() - start)

        print("CSV aggregation results:", csv_result)
        print("Parquet aggregation results:", parquet_result)
        print("Results identical:", csv_result == parquet_result)

        print("CSV run times (seconds):", [round(t, 4) for t in csv_times])
        print("Parquet run times (seconds):", [
              round(t, 4) for t in parquet_times])

        csv_median = statistics.median(csv_times)
        parquet_median = statistics.median(parquet_times)

        print("CSV median time:", round(csv_median, 4), "seconds")
        print("Parquet median time:", round(parquet_median, 4), "seconds")

        print("\n========== CSV EXECUTION PLAN ==========")

        csv_df.select("status").groupBy("status").count().explain(
            mode="formatted"
        )

        print("\n========== PARQUET EXECUTION PLAN ==========")

        parquet_df.select("status").groupBy("status").count().explain(
            mode="formatted"
        )

        # Partition Parquet dataset by application status
        print("\n========== PARQUET PARTITIONING ==========")

        partitioned_path = (
            PROJECT_ROOT
            / "data"
            / "processed"
            / "applications_partitioned_by_status"
        )

        distinct_status_count = csv_df.select("status").distinct().count()

        print("Distinct application statuses:", distinct_status_count)

        if partitioned_path.exists():
            print("Partitioned dataset already exists. Skipping write.")
        else:
            (
                csv_df.write
                .mode("errorifexists")
                .partitionBy("status")
                .parquet(str(partitioned_path))
            )
            print("Partitioned Parquet dataset created.")

        print("\nPartition directories:")

        for path in sorted(partitioned_path.iterdir()):
            if path.is_dir():
                print(" -", path.name)

        partitioned_df = spark.read.parquet(str(partitioned_path))

        print("\nPartitioned record count:", partitioned_df.count())
        print("Partitioned schema:")
        partitioned_df.printSchema()

        print("\n========== PARTITION PRUNING ==========")

        selected_df = partitioned_df.filter(
            partitioned_df.status == "Selected"
        )

        print("Selected applications:", selected_df.count())

        print("\nPartition pruning execution plan:")

        selected_df.explain(mode="formatted")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
