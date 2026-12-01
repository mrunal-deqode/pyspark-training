from pyspark.sql import functions as F

from src.spark_processing.session import create_spark_session
from src.data_generation.config import PROJECT_ROOT


def main():
    spark = create_spark_session()

    try:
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
        )

        print("Total applications:", applications_df.count())

        print("\nJob ID distribution:")
        applications_df.groupBy("job_id").count() \
            .orderBy(F.desc("count")) \
            .show(10, truncate=False)

        print("\nPartition count:", applications_df.rdd.getNumPartitions())

        print("\nRecords per input partition:")

        def count_partition(index, rows):
            count = sum(1 for _ in rows)
            yield (index, count)

        partition_counts = (
            applications_df.rdd
            .mapPartitionsWithIndex(count_partition)
            .collect()
        )

        for partition_id, record_count in partition_counts:
            print(
                f"Partition {partition_id}: "
                f"{record_count} records"
            )

        print("\n" + "=" * 60)
        print("SHUFFLE PARTITION SKEW ANALYSIS")
        print("=" * 60)

        shuffled_df = applications_df.repartition(4, "job_id")

        print("\n" + "=" * 60)
        print("SKEWED AGGREGATION")
        print("=" * 60)

        aggregated_df = (
            shuffled_df
            .groupBy("job_id")
            .count()
        )

        print("\nAggregation physical plan:")
        aggregated_df.explain("formatted")

        print("\nAggregation results:")
        aggregated_df.orderBy(
            F.desc("count")
        ).show(10, truncate=False)

        print("\nPhysical execution plan:")
        shuffled_df.explain("formatted")

        print(
            "Shuffle partitions:",
            shuffled_df.rdd.getNumPartitions()
        )

        def analyze_partition(index, rows):
            total = 0
            hot_key_count = 0

            for row in rows:
                total += 1

                if row.job_id == 1:
                    hot_key_count += 1

            yield (index, total, hot_key_count)

        partition_results = (
            shuffled_df.rdd
            .mapPartitionsWithIndex(analyze_partition)
            .collect()
        )

        for partition_id, total, hot_count in partition_results:
            print(
                f"Partition {partition_id}: "
                f"Total={total}, "
                f"Hot job records={hot_count}"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
