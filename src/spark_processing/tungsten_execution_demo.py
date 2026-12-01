
from pyspark.sql.functions import when, col

from src.spark_processing.session import create_spark_session
from src.spark_processing.data_loader import load_recruitment_data


def main():
    spark = create_spark_session()

    try:
        _, _, _, applications_df = load_recruitment_data(spark)

        # Recruitment analytics transformation
        analytics_df = (
            applications_df
            .filter(col("years_of_experience") >= 5)
            .select(
                "candidate_id",
                "years_of_experience",
                "status"
            )
            .withColumn(
                "experience_level",
                when(col("years_of_experience") >= 10, "Senior")
                .when(col("years_of_experience") >= 5, "Mid-Level")
                .otherwise("Junior")
            )
        )

        print("\n========== PHYSICAL EXECUTION PLAN ==========")
        analytics_df.explain()

        print("\n========== GENERATED CODE ==========")
        analytics_df.explain("codegen")

        print("\n========== EXECUTION ==========")
        print("Total records:", analytics_df.count())

        print("\nExperience level distribution:")
        analytics_df.groupBy("experience_level").count().show()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
