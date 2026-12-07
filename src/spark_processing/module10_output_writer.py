
from pathlib import Path

from pyspark.sql import functions as F


def write_business_outputs(
    job_type_summary,
    top_three_per_job,
    monthly_running_total,
    output_dir,
):
    """Write all three validated business outputs as partitioned Parquet."""

    output_dir = Path(output_dir)

    monthly_output = monthly_running_total.withColumn(
        "application_year",
        F.substring("application_month", 1, 4)
    )

    outputs = [
        (
            job_type_summary,
            "job_type_summary",
            "job_type",
        ),
        (
            top_three_per_job,
            "top_three_per_job",
            "job_type",
        ),
        (
            monthly_output,
            "monthly_running_total",
            "application_year",
        ),
    ]

    for dataframe, output_name, partition_column in outputs:
        destination = output_dir / output_name

        (
            dataframe.write
            .mode("overwrite")
            .partitionBy(partition_column)
            .parquet(str(destination))
        )

        print(f"Written: {destination}")
        print(f"Partition column: {partition_column}")

    print("\nAll three business outputs written successfully.")
