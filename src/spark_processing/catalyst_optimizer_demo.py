
from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def main():
    spark = create_spark_session()

    try:
        _, _, _, applications_df = load_recruitment_data(spark)

        # Recruitment analytics pipeline
        result_df = (
            applications_df
            .filter(applications_df.years_of_experience >= 5)
            .select(
                "candidate_id",
                "job_id",
                "years_of_experience",
                "status"
            )
            .groupBy("status")
            .count()
        )

        print("\n========== CATALYST QUERY PLAN ==========\n")

        result_df.explain(True)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
