from src.data_generation.config import PROJECT_ROOT, RANDOM_SEED
from pathlib import Path
import random
import csv


OUTPUT_DIR = PROJECT_ROOT / "data" / "test"
OUTPUT_FILE = OUTPUT_DIR / "skewed_applications.csv"

TOTAL_APPLICATIONS = 100_000
HOT_JOB_ID = 1
HOT_JOB_PERCENTAGE = 0.80
TOTAL_JOBS = 200


def generate_skewed_applications():
    random.seed(RANDOM_SEED)

    hot_job_count = int(
        TOTAL_APPLICATIONS * HOT_JOB_PERCENTAGE
    )

    other_job_count = TOTAL_APPLICATIONS - hot_job_count

    applications = []

    # 80% of applications target one popular job.
    for application_id in range(1, hot_job_count + 1):
        applications.append({
            "id": application_id,
            "candidate_id": application_id,
            "job_id": HOT_JOB_ID,
            "years_of_experience": round(
                random.uniform(0, 12), 1
            ),
            "status": random.choice([
                "Applied",
                "Under Review",
                "Shortlisted",
                "Interview Scheduled",
                "Rejected",
                "Selected",
            ]),
        })

    # Remaining applications are distributed
    # across the other job IDs.
    for application_id in range(
        hot_job_count + 1,
        TOTAL_APPLICATIONS + 1
    ):
        applications.append({
            "id": application_id,
            "candidate_id": application_id,
            "job_id": random.randint(2, TOTAL_JOBS),
            "years_of_experience": round(
                random.uniform(0, 12), 1
            ),
            "status": random.choice([
                "Applied",
                "Under Review",
                "Shortlisted",
                "Interview Scheduled",
                "Rejected",
                "Selected",
            ]),
        })

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    fieldnames = [
        "id",
        "candidate_id",
        "job_id",
        "years_of_experience",
        "status",
    ]

    with OUTPUT_FILE.open(
        "w",
        newline="",
        encoding="utf-8"
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fieldnames
        )
        writer.writeheader()
        writer.writerows(applications)

    print("Skewed dataset generated successfully!")
    print(f"Output file       : {OUTPUT_FILE}")
    print(f"Total applications: {TOTAL_APPLICATIONS}")
    print(f"Hot job ID        : {HOT_JOB_ID}")
    print(f"Hot job records   : {hot_job_count}")
    print(f"Other records     : {other_job_count}")
    print(
        f"Hot job percentage: "
        f"{HOT_JOB_PERCENTAGE * 100:.0f}%"
    )


if __name__ == "__main__":
    generate_skewed_applications()
