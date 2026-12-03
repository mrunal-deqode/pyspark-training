from pyspark.sql import SparkSession


def validate_package(_):
    # Import inside the worker process, not on the driver.
    from src.spark_processing.deployment_utils import classify_experience

    return [
        classify_experience(1),
        classify_experience(3),
        classify_experience(7)
    ]


if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("PackageWorkerValidation")
        .getOrCreate()
    )

    try:
        results = (
            spark.sparkContext
            .parallelize([1, 2, 3, 4], 4)
            .map(validate_package)
            .collect()
        )

        print("\nWorker package validation results:")
        for result in results:
            print(result)

    finally:
        spark.stop()
