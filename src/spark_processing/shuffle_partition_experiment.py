
import time

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def run_experiment(spark, applications_df, partition_count):
    print(f"\n========== SHUFFLE PARTITIONS: {partition_count} ==========")

    spark.conf.set("spark.sql.shuffle.partitions", partition_count)

    start_time = time.perf_counter()

    result_df = (
        applications_df
        .groupBy("status")
        .count()
    )

    # Inspect the physical execution plan
    result_df.explain()

    # Trigger execution
    results = result_df.collect()

    elapsed = time.perf_counter() - start_time

    print(f"Number of status categories: {len(results)}")
    print(f"Execution time: {elapsed:.4f} seconds")

    return elapsed


def main():
    spark = create_spark_session()

    try:
        # Disable AQE temporarily to observe configured shuffle partitions.
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        _, _, _, applications_df = load_recruitment_data(spark)

        timings = {}

        for partition_count in [4, 20, 200]:
            timings[partition_count] = run_experiment(
                spark,
                applications_df,
                partition_count
            )

        print("\n========== FINAL COMPARISON ==========")

        for partition_count, elapsed in timings.items():
            print(
                f"{partition_count} partitions: "
                f"{elapsed:.4f} seconds"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
