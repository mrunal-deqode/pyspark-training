
import argparse
from pathlib import Path

from pyspark import StorageLevel

from src.data_generation.config import PROJECT_ROOT, RAW_DATA_DIR
from src.spark_processing.session import create_spark_session
from src.spark_processing.module10_cleaning_enrichment import (
    build_enriched_applications,
)
from src.spark_processing.module10_business_aggregations import (
    build_business_aggregations,
)
from src.spark_processing.module10_output_writer import (
    write_business_outputs,
)


def parse_arguments():
    parser = argparse.ArgumentParser(
        description="Run the Module 10 recruitment analytics pipeline."
    )

    parser.add_argument(
        "--input-dir",
        type=Path,
        default=RAW_DATA_DIR,
        help="Directory containing the four raw recruitment CSV files.",
    )

    parser.add_argument(
        "--output-dir",
        type=Path,
        default=PROJECT_ROOT / "data" / "processed" / "module10",
        help="Directory where partitioned Parquet outputs will be written.",
    )

    return parser.parse_args()


def validate_written_outputs(spark, output_dir):
    expected_rows = {
        "job_type_summary": 3,
        "top_three_per_job": 600,
        "monthly_running_total": 25,
    }

    print("\n========== OUTPUT READ-BACK VALIDATION ==========")

    for output_name, expected_count in expected_rows.items():
        output_path = output_dir / output_name

        result_df = spark.read.parquet(str(output_path))
        actual_count = result_df.count()

        print(
            f"{output_name}: "
            f"expected={expected_count}, actual={actual_count}"
        )

        if actual_count != expected_count:
            raise ValueError(
                f"OUTPUT VALIDATION FAILED: {output_name} "
                f"expected {expected_count} rows, got {actual_count}."
            )

    print("OUTPUT VALIDATION: All three outputs passed.")


def run_pipeline(input_dir, output_dir):
    spark = create_spark_session()
    enriched = None

    try:
        print("\n========== MODULE 10 PIPELINE STARTED ==========")
        print(f"Input directory: {input_dir}")
        print(f"Output directory: {output_dir}")

        # 1. Load, validate, clean, deduplicate and enrich.
        enriched = build_enriched_applications(
            spark,
            raw_data_dir=input_dir,
        )

        # 2. Cache enriched data because all three aggregations reuse it.
        enriched.persist(StorageLevel.MEMORY_AND_DISK)
        enriched.count()

        # 3. Build and validate the three business outputs.
        summary, top_three, monthly = build_business_aggregations(
            enriched
        )

        # 4. Write partitioned Parquet outputs.
        write_business_outputs(
            summary,
            top_three,
            monthly,
            output_dir,
        )

        # 5. Read outputs back and validate their row counts.
        validate_written_outputs(spark, output_dir)

        print("\n========== MODULE 10 PIPELINE COMPLETED ==========")

    finally:
        if enriched is not None:
            enriched.unpersist()

        spark.stop()


def main():
    args = parse_arguments()

    run_pipeline(
        input_dir=args.input_dir,
        output_dir=args.output_dir,
    )


if __name__ == "__main__":
    main()
