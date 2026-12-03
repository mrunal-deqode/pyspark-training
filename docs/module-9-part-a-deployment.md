# Module 9 — Part A: Deployment & Job Submission

## 1. Objective

Run the Recruitment Analytics PySpark application using `spark-submit`,
distribute shared Python code, and test it on a Spark Standalone cluster.

## 2. Implementation

- `deployment_job.py`: Main Spark application.
- `deployment_utils.py`: Reusable experience classification function.
- `package_worker_validation.py`: Validates Python package availability in workers.
- `dist/recruitment_spark_package.zip`: Shared Python package.
- `docker-compose.spark.yml`: Spark Master and Worker configuration.

## 3. Execution

- Local execution using `spark-submit`: Successful.
- Python package distribution using `--py-files`: Successful.
- Docker Spark Standalone cluster: Master and Worker registered successfully.
- Cluster submission using client deploy mode: Successful.
- Two executors ran on the Worker container.

## 4. Results

| Metric                 |     Result |
| ---------------------- | ---------: |
| Applications processed |      5,000 |
| Jobs processed         |        200 |
| Junior candidates      |        814 |
| Mid-Level candidates   |      1,267 |
| Senior candidates      |      2,919 |
| Executors              |          2 |
| Application duration   | 25 seconds |

## 5. Key Decisions

- Used ZIP packaging with `--py-files` to distribute shared code.
- Used one Worker with 2 cores and 2 GB memory.
- Allocated two executors with 1 core and 1 GB memory each.
- Used client deploy mode for the cluster submission.

## 6. Limitations

- Master and Worker ran in separate Docker containers on the same machine.
- Cluster deploy mode was not tested.
- YARN and Kubernetes were not deployed.

