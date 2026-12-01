
from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def main():
    spark = create_spark_session()

    try:
        _, _, _, applications_df = load_recruitment_data(spark)

        # Pipeline A: Narrow transformations
        print("\n========== PIPELINE A: NARROW TRANSFORMATIONS ==========")

        narrow_df = (
            applications_df
            .filter(applications_df.years_of_experience >= 5)
            .select("candidate_id", "job_id", "status")
        )

        narrow_df.explain()

        print(f"Narrow pipeline count: {narrow_df.count()}")

        # Pipeline B: Wide transformation
        print("\n========== PIPELINE B: WIDE TRANSFORMATION ==========")

        wide_df = (
            applications_df
            .filter(applications_df.years_of_experience >= 5)
            .groupBy("status")
            .count()
        )

        wide_df.explain()

        print("Wide pipeline results:")
        wide_df.show()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
