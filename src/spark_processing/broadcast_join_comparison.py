
import time

from pyspark.sql import functions as F

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def measure_join(joined_df, label):
    print("\n" + "=" * 65)
    print(label)
    print("=" * 65)

    print("\nPhysical Execution Plan:")
    joined_df.explain("formatted")

    start = time.perf_counter()

    result_count = joined_df.count()

    elapsed = time.perf_counter() - start

    print("\nResult count:", result_count)
    print(f"Execution time: {elapsed:.4f} seconds")

    return result_count, elapsed


def main():
    spark = create_spark_session()

    try:
        # Disable AQE for a predictable physical-plan comparison.
        spark.conf.set("spark.sql.adaptive.enabled", "false")

        # Disable automatic broadcast for the baseline.
        spark.conf.set(
            "spark.sql.autoBroadcastJoinThreshold", "-1"
        )

        print(
            "AQE enabled:",
            spark.conf.get("spark.sql.adaptive.enabled")
        )

        print(
            "Auto broadcast threshold:",
            spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
        )

        users_df, profiles_df, jobs_df, applications_df = (
            load_recruitment_data(spark)
        )

        print("\nDataset sizes:")
        print("Applications:", applications_df.count())
        print("Jobs:", jobs_df.count())

        applications = applications_df.select(
            "id",
            "candidate_id",
            "job_id",
            "status"
        ).alias("a")

        jobs = jobs_df.select(
            "id",
            "title",
            "job_type",
            "location"
        ).alias("j")

        # Experiment 1: Sort Merge Join
        sort_merge_join = applications.join(
            jobs,
            F.col("a.job_id") == F.col("j.id"),
            "inner"
        ).select(
            F.col("a.id").alias("application_id"),
            F.col("a.candidate_id"),
            F.col("a.job_id"),
            F.col("a.status"),
            F.col("j.title"),
            F.col("j.job_type"),
            F.col("j.location")
        )

        sort_merge_count, sort_merge_time = measure_join(
            sort_merge_join,
            "EXPERIMENT 1: SORT MERGE JOIN"
        )

        # Experiment 2: Forced Broadcast Hash Join
        broadcast_join = applications.join(
            F.broadcast(jobs),
            F.col("a.job_id") == F.col("j.id"),
            "inner"
        ).select(
            F.col("a.id").alias("application_id"),
            F.col("a.candidate_id"),
            F.col("a.job_id"),
            F.col("a.status"),
            F.col("j.title"),
            F.col("j.job_type"),
            F.col("j.location")
        )

        broadcast_count, broadcast_time = measure_join(
            broadcast_join,
            "EXPERIMENT 2: FORCED BROADCAST HASH JOIN"
        )

        print("\n" + "=" * 65)
        print("FINAL COMPARISON")
        print("=" * 65)

        print("Sort Merge Join count:", sort_merge_count)
        print("Broadcast Join count:", broadcast_count)

        print("Results identical:", sort_merge_count == broadcast_count)

        print(f"\nSort Merge Join: {sort_merge_time:.4f} seconds")
        print(f"Broadcast Join  : {broadcast_time:.4f} seconds")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
