
import time

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def run_without_cache(applications_df):
    print("\n========== WITHOUT CACHE ==========")

    start_time = time.perf_counter()

    # Action 1: Count all applications
    total = applications_df.count()
    print(f"Total applications: {total}")

    # Action 2: Count applications by status
    status_counts = (
        applications_df
        .groupBy("status")
        .count()
        .collect()
    )
    print(f"Status categories: {len(status_counts)}")

    # Action 3: Count applications by candidate
    candidate_counts = (
        applications_df
        .groupBy("candidate_id")
        .count()
        .collect()
    )
    print(f"Unique candidates: {len(candidate_counts)}")

    elapsed = time.perf_counter() - start_time

    print(f"Without cache total time: {elapsed:.4f} seconds")

    return elapsed


def run_with_cache(applications_df):
    print("\n========== WITH CACHE ==========")

    start_time = time.perf_counter()

    cached_df = applications_df.cache()

    # Action 1: Count all applications.
    # This also materializes the cached DataFrame.
    total = cached_df.count()
    print(f"Total applications: {total}")

    # Action 2: Reuse cached DataFrame
    status_counts = (
        cached_df
        .groupBy("status")
        .count()
        .collect()
    )
    print(f"Status categories: {len(status_counts)}")

    # Action 3: Reuse cached DataFrame
    candidate_counts = (
        cached_df
        .groupBy("candidate_id")
        .count()
        .collect()
    )
    print(f"Unique candidates: {len(candidate_counts)}")

    elapsed = time.perf_counter() - start_time

    print(f"With cache total time: {elapsed:.4f} seconds")

    cached_df.unpersist()

    return elapsed


def main():
    spark = create_spark_session()

    try:
        _, _, _, applications_df = load_recruitment_data(spark)

        without_cache_time = run_without_cache(applications_df)

        with_cache_time = run_with_cache(applications_df)

        print("\n========== PERFORMANCE COMPARISON ==========")
        print(f"Without cache: {without_cache_time:.4f} seconds")
        print(f"With cache:    {with_cache_time:.4f} seconds")

        difference = without_cache_time - with_cache_time

        if difference > 0:
            print(f"Cache saved: {difference:.4f} seconds")
        elif difference < 0:
            print(f"Cache overhead: {abs(difference):.4f} seconds")
        else:
            print("Both approaches took approximately the same time.")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
