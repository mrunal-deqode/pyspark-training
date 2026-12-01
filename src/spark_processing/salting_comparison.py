import time

from pyspark.sql import functions as F

from src.spark_processing.session import create_spark_session
from src.data_generation.config import PROJECT_ROOT


NUM_PARTITIONS = 8
NUM_SALTS = 8
HOT_JOB_ID = 1


def print_partition_distribution(df, label):
    print(f"\n{label}")

    def count_records(index, rows):
        total = 0
        hot_records = 0

        for row in rows:
            total += 1

            if row.job_id == HOT_JOB_ID:
                hot_records += 1

        yield (index, total, hot_records)

    results = (
        df.rdd
        .mapPartitionsWithIndex(count_records)
        .collect()
    )

    for partition_id, total, hot_records in results:
        print(
            f"Partition {partition_id}: "
            f"Total={total}, Hot job records={hot_records}"
        )


def measure_baseline(applications_df):
    print("\n" + "=" * 65)
    print("BASELINE: AGGREGATION WITHOUT SALTING")
    print("=" * 65)

    baseline_partitioned = applications_df.repartition(
        NUM_PARTITIONS, "job_id"
    )

    print_partition_distribution(
        baseline_partitioned,
        "BASELINE PARTITION DISTRIBUTION"
    )

    start = time.perf_counter()

    baseline = baseline_partitioned.groupBy("job_id").count()

    baseline.explain("formatted")
    results = baseline.collect()

    elapsed = time.perf_counter() - start

    print(f"\nBaseline execution time: {elapsed:.4f} seconds")
    print("Number of job groups:", len(results))

    return results, elapsed


def measure_salted(applications_df):
    print("\n" + "=" * 65)
    print("SALTED: TWO-STAGE AGGREGATION")
    print("=" * 65)

    salted_df = applications_df.withColumn(
        "salt",
        F.when(
            F.col("job_id") == HOT_JOB_ID,
            F.pmod(F.col("id"), F.lit(NUM_SALTS))
        ).otherwise(F.lit(0))
    )

    salted_partitioned = salted_df.repartition(
        NUM_PARTITIONS, "job_id", "salt"
    )

    print_partition_distribution(
        salted_partitioned,
        "SALTED PARTITION DISTRIBUTION"
    )

    start = time.perf_counter()

    partial_counts = (
        salted_partitioned
        .groupBy("job_id", "salt")
        .count()
    )

    final_counts = (
        partial_counts
        .groupBy("job_id")
        .agg(F.sum("count").alias("count"))
    )

    final_counts.explain("formatted")
    results = final_counts.collect()

    elapsed = time.perf_counter() - start

    print(f"\nSalted execution time: {elapsed:.4f} seconds")
    print("Number of job groups:", len(results))

    return results, elapsed


def main():
    spark = create_spark_session()

    try:
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        print("AQE enabled:", spark.conf.get("spark.sql.adaptive.enabled"))
        print("Shuffle partitions:", spark.conf.get(
            "spark.sql.shuffle.partitions"))

        file_path = (
            PROJECT_ROOT
            / "data"
            / "test"
            / "skewed_applications.csv"
        )

        applications_df = (
            spark.read
            .option("header", True)
            .option("inferSchema", True)
            .csv(str(file_path))
            .select("id", "job_id")
        )

        baseline_results, baseline_time = measure_baseline(
            applications_df
        )

        salted_results, salted_time = measure_salted(
            applications_df
        )

        baseline_dict = {
            row["job_id"]: row["count"]
            for row in baseline_results
        }

        salted_dict = {
            row["job_id"]: row["count"]
            for row in salted_results
        }

        print("\n" + "=" * 65)
        print("RESULT VALIDATION")
        print("=" * 65)

        print("Baseline groups:", len(baseline_dict))
        print("Salted groups:", len(salted_dict))
        print("Results identical:", baseline_dict == salted_dict)
        print("Hot job baseline count:", baseline_dict.get(HOT_JOB_ID))
        print("Hot job salted count:", salted_dict.get(HOT_JOB_ID))

        print("\nTiming comparison:")
        print(f"Baseline: {baseline_time:.4f} seconds")
        print(f"Salted  : {salted_time:.4f} seconds")

        input("\nInspect Spark UI, then press Enter to stop Spark...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
