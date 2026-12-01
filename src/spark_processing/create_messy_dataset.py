import csv
import random
from pathlib import Path

SOURCE = Path("data/raw/applications.csv")
OUTPUT = Path("data/test/cleaning/messy_applications.csv")

with SOURCE.open("r", newline="", encoding="utf-8") as file:
    rows = list(csv.DictReader(file))

# Keep a small, reproducible sample for cleaning exercises.
random.seed(42)
sample = random.sample(rows, 100)

messy_rows = [row.copy() for row in sample]

# Introduce missing values.
messy_rows[0]["years_of_experience"] = ""
messy_rows[1]["status"] = ""
messy_rows[2]["years_of_experience"] = ""

# Introduce inconsistent formatting.
messy_rows[3]["status"] = " shortlisted "
messy_rows[4]["status"] = "REJECTED"
messy_rows[5]["status"] = " applied "

# Introduce invalid numeric values.
messy_rows[6]["years_of_experience"] = "unknown"
messy_rows[7]["years_of_experience"] = "-5"

# Introduce exact duplicate rows.
messy_rows.append(messy_rows[8].copy())

# Introduce a conflicting record with an existing application ID.
conflicting = messy_rows[9].copy()
conflicting["status"] = "Selected"
messy_rows.append(conflicting)

OUTPUT.parent.mkdir(parents=True, exist_ok=True)

with OUTPUT.open("w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(messy_rows)

print(f"Created: {OUTPUT}")
print(f"Original sample rows: {len(sample)}")
print(f"Messy dataset rows: {len(messy_rows)}")
print(f"Columns: {list(rows[0].keys())}")
