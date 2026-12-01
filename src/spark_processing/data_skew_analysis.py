from pyspark.sql import functions as F

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def analyze_key_distribution(applications_df, key_column):
    print("\n" + "=" * 65)
    print(f"DATA DISTRIBUTION ANALYSIS: {key_column}")
    print("=" * 65)

    key_counts = (
        applications_df
        .groupBy(key_column)
        .count()
    )

    summary = key_counts.agg(
        F.count("*").alias("distinct_keys"),
        F.max("count").alias("maximum_records"),
        F.avg("count").alias("average_records"),
    ).first()

    max_to_avg = (
        summary["maximum_records"] / summary["average_records"]
        if summary["average_records"] else 0
    )

    print(f"Distinct keys       : {summary['distinct_keys']}")
    print(f"Maximum records     : {summary['maximum_records']}")
    print(f"Average records     : {summary['average_records']:.2f}")
    print(f"Maximum/Average     : {max_to_avg:.2f}x")

    print("\nTop 10 most frequent keys:")

    key_counts.orderBy(
        F.desc("count")
    ).show(10, truncate=False)


def main():
    spark = create_spark_session()

    try:
        _, _, _, applications_df = load_recruitment_data(spark)

        print("Total applications:", applications_df.count())

        analyze_key_distribution(applications_df, "job_id")
        analyze_key_distribution(applications_df, "candidate_id")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
