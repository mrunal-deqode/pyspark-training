
from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def main():
    spark = create_spark_session()

    try:
        _, _, _, applications_df = load_recruitment_data(spark)

        print("\n========== JOB 1: NARROW PIPELINE ==========")

        narrow_df = (
            applications_df
            .filter(applications_df.years_of_experience >= 5)
            .select("candidate_id", "status")
        )

        print("Narrow count:", narrow_df.count())

        print("\n========== JOB 2: WIDE PIPELINE ==========")

        wide_df = (
            applications_df
            .groupBy("status")
            .count()
        )

        wide_df.show()

        print("\n========== JOB 3: JOIN PIPELINE ==========")

        _, _, jobs_df, applications_df = load_recruitment_data(spark)

        joined_df = applications_df.join(
            jobs_df,
            applications_df.job_id == jobs_df.id,
            "inner"
        )

        print("Joined records:", joined_df.count())

        print("\n========== KEEPING SPARK UI ALIVE ==========")
        print("Spark UI:", spark.sparkContext.uiWebUrl)

        input("Inspect the Spark UI, then press ENTER to stop...")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
