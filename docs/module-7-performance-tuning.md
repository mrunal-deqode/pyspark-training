# Module 7 – Performance Tuning

## 1. Module Overview

This module focuses on identifying and improving Spark performance issues through:

- Data skew and salting
- Broadcast joins
- Spark configuration tuning
- Executor memory and cores
- Spark UI task-level analysis

The experiments use the Recruitment Analytics project and a separate synthetic dataset for deliberately introducing data skew.

---

## 2. Data Skew Analysis

### 2.1 Original Recruitment Dataset

The original applications dataset contains 5,000 records.

Distribution analysis:

| Column       | Distinct values | Maximum count | Average count | Max/Average |
| ------------ | --------------: | ------------: | ------------: | ----------: |
| job_id       |             200 |            41 |            25 |       1.64x |
| candidate_id |           1,848 |            10 |          2.71 |       3.70x |

The original dataset did not demonstrate severe data skew.

Therefore, a separate synthetic dataset was created without modifying the original recruitment data.

### 2.2 Synthetic Skewed Dataset

File: `data/test/skewed_applications.csv`

Generator: `src/data_generation/skewed_applications_generator.py`

Dataset characteristics:

- Total records: 100,000
- Total job IDs: 200
- Hot key: job_id = 1
- Hot-key records: 80,000
- Hot-key percentage: 80%
- Remaining records: 20,000
- Remaining job IDs: 2–200

The dataset was generated deterministically using random seed 42.

### 2.3 Partition Distribution Before Salting

Eight partitions were created using:

`repartition(8, "job_id")`

Observed distribution:

| Partition | Total records | Hot-key records |
| --------- | ------------: | --------------: |
| 0         |         1,702 |               0 |
| 1         |         2,526 |               0 |
| 2         |         2,560 |               0 |
| 3         |        83,225 |          80,000 |
| 4         |         2,106 |               0 |
| 5         |         3,102 |               0 |
| 6         |         2,477 |               0 |
| 7         |         2,302 |               0 |

All records belonging to job_id 1 were assigned to one partition.

This demonstrates severe partition imbalance caused by a hot key.

### 2.4 Salting Implementation

Salting was implemented using eight salt values.

For the hot key:

`salt = pmod(id, 8)`

For other job IDs:

`salt = 0`

The data was repartitioned using:

`repartition(8, "job_id", "salt")`

Two-stage aggregation was performed:

1. First aggregation: group by job_id and salt.
2. Second aggregation: group by job_id and sum the partial counts.

### 2.5 Partition Distribution After Salting

Observed distribution:

| Partition | Total records | Hot-key records |
| --------- | ------------: | --------------: |
| 0         |         2,166 |               0 |
| 1         |        42,698 |          40,000 |
| 2         |         2,997 |               0 |
| 3         |         2,265 |               0 |
| 4         |        22,312 |          20,000 |
| 5         |        12,524 |          10,000 |
| 6         |         2,159 |               0 |
| 7         |        12,879 |          10,000 |

The hot key was distributed across four partitions instead of one.

The distribution was improved but not perfectly balanced. Hash partitioning does not guarantee that every salt value maps to a different partition.

### 2.6 Aggregation Performance Comparison

AQE was disabled for this experiment.

| Measurement       | Baseline |   Salted |
| ----------------- | -------: | -------: |
| Execution time    | 1.7298 s | 1.2286 s |
| Number of groups  |      200 |      200 |
| Hot-key count     |   80,000 |   80,000 |
| Results identical |      Yes |      Yes |

The salted implementation was approximately 28.98% faster in this single observed run.

This is an experimental result, not a universal performance guarantee.

Salting introduces additional aggregation and shuffle operations. It should be applied only when measurements justify it.

### 2.7 Spark UI Observations

The Spark UI was used to inspect partition-distribution diagnostic stages and aggregation stages.

#### Partition-distribution diagnostic stages

| Measurement                  | Baseline Stage 3 | Salted Stage 7 |
| ---------------------------- | ---------------: | -------------: |
| Tasks                        |                8 |              8 |
| Minimum displayed duration   |              3 s |          67 ms |
| Median displayed duration    |              3 s |          0.3 s |
| Maximum displayed duration   |              3 s |          0.6 s |
| Maximum shuffle-read records |           83,225 |         42,698 |

#### Aggregation stages

| Measurement                  | Baseline Stage 5 | Salted Stage 9 |
| ---------------------------- | ---------------: | -------------: |
| Tasks                        |                8 |              8 |
| Minimum duration             |            0.2 s |          0.2 s |
| Median duration              |            0.2 s |          0.3 s |
| Maximum duration             |            0.4 s |          0.3 s |
| Maximum shuffle-read records |           83,225 |         42,698 |

Important interpretation:

- Stages 3 and 7 are partition-distribution diagnostic stages.
- Stages 5 and 9 are aggregation stages.
- Spark UI duration values are displayed with limited precision.
- Partial aggregation reduces the amount of data shuffled for a simple groupBy count.
- Salting improved partition distribution, but the aggregation-stage duration improvement was modest.

---

## 3. Broadcast Joins

### 3.1 Experiment Design

The recruitment datasets were used:

| Dataset      | Records |
| ------------ | ------: |
| Applications |   5,000 |
| Jobs         |     200 |

Join condition:

`applications_df.job_id == jobs_df.id`

The smaller jobs DataFrame was selected as the broadcast side.

### 3.2 Sort Merge Join

Automatic broadcasting was disabled using:

`spark.sql.autoBroadcastJoinThreshold = -1`

Observed physical plan:

- Scan CSV
- Exchange
- Sort
- SortMergeJoin

Both datasets were shuffled and sorted before the join.

Observed execution time: 1.1355 seconds.

### 3.3 Broadcast Hash Join

The DataFrame broadcast hint was used:

`F.broadcast(jobs)`

Observed physical plan:

- Scan CSV
- BroadcastExchange
- BroadcastHashJoin

The jobs DataFrame was broadcast to the executors and used to build a hash table.

Observed execution time: 0.5343 seconds.

### 3.4 Comparison

| Measurement       | Sort Merge Join | Broadcast Hash Join |
| ----------------- | --------------: | ------------------: |
| Result records    |           5,000 |               5,000 |
| Physical join     |   SortMergeJoin |   BroadcastHashJoin |
| Execution time    |        1.1355 s |            0.5343 s |
| Results identical |             Yes |                 Yes |

The broadcast join was approximately 52.94% faster in this single observed run.

It was approximately 2.13 times as fast.

This result is specific to the local experiment and dataset size.

### 3.5 Important Concepts

- `spark.sql.autoBroadcastJoinThreshold`: Controls the size threshold for automatic broadcast joins.
- `F.broadcast()`: Explicitly hints Spark to broadcast a DataFrame.
- `BroadcastExchange`: Prepares the broadcast relation.
- `BroadcastHashJoin`: Performs the join using a broadcast hash table.
- `BuildRight`: Indicates that the right-side relation is used to build the hash table.

Broadcasting a large dataset can cause executor memory pressure. The size of the broadcast relation must be considered.

---

## 4. Spark Configuration and Resource Tuning

### 4.1 Current Spark Configuration

Source: `src/spark_processing/session.py`

Current implementation:

```python
SparkSession.builder
    .appName("RecruitmentAnalytics")
    .master("local[*]")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
```

Observed runtime configuration:

| Setting                  | Observed value            |
| ------------------------ | ------------------------- |
| Spark master             | local[*]                  |
| Default parallelism      | 8                         |
| Shuffle partitions       | 4                         |
| Adaptive Query Execution | true by default           |
| Executor memory          | Not explicitly configured |
| Executor cores           | Not explicitly configured |

For the skew and broadcast experiments, AQE was explicitly disabled to make the physical-plan comparisons predictable.

### 4.2 Hardware Resources

Observed machine configuration:

| Resource                     | Value                          |
| ---------------------------- | ------------------------------ |
| Processor                    | Intel Core i7-1165G7, 11th Gen |
| Physical CPU cores           | 4                              |
| Logical processors           | 8                              |
| Total RAM                    | 15 GiB                         |
| Available RAM at measurement | 6.7 GiB                        |
| Swap                         | 2 GiB                          |

### 4.3 Executor Memory

Executor memory is the memory allocated to a Spark executor for tasks, execution, storage, and related processing.

Insufficient memory can lead to:

- Increased garbage collection
- Memory spilling
- Out-of-memory errors

Memory allocation should consider the operating system and other applications.

### 4.4 Executor Cores

Executor cores determine how many tasks an executor can execute concurrently.

More cores can increase task concurrency, but they also increase simultaneous resource consumption.

The appropriate value depends on available CPU resources and workload characteristics.

### 4.5 Shuffle Partitions

`spark.sql.shuffle.partitions` controls the default number of partitions for shuffle operations such as joins and aggregations.

The project currently uses four shuffle partitions.

A suitable partition count depends on:

- Data volume
- Available CPU resources
- Task size
- Shuffle volume
- Workload characteristics

The best value should be determined through measurement.

### 4.6 Adaptive Query Execution

AQE is enabled by default in the project session.

AQE can optimize physical execution at runtime, including adapting shuffle partitioning and handling certain skewed joins.

The setting `spark.sql.adaptive.skewJoin.enabled` relates to skewed joins; it does not automatically solve ordinary groupBy aggregation skew.

### 4.7 Local Mode vs Distributed Cluster

The project currently uses:

`master("local[*]")`

This is local execution using available logical processors.

Executor memory and executor core configuration in a distributed cluster are different from local-mode resource management.

For a future distributed deployment, resource sizing should consider:

- Worker-node memory
- Available CPU cores
- Number of executors
- Concurrent applications
- Dataset size
- Shuffle and caching requirements

No distributed cluster sizing benchmark was performed in this module.

### 4.8 Configuration Decision

The existing local Spark configuration was retained.

Reasons:

- The current training dataset contains 5,000 application records.
- The machine has eight logical processors.
- Available RAM was approximately 6.7 GiB at measurement time.
- Shuffle partition tuning should be based on workload measurements.
- No evidence justified changing the existing project configuration.

---

## 5. Key Learnings

1. Data skew occurs when some partitions contain significantly more records than others.
2. Hot keys can create uneven partition workloads.
3. Salting distributes hot-key records across multiple composite keys.
4. Two-stage aggregation is required to combine salted partial results.
5. Salting introduces additional shuffle and aggregation overhead.
6. Spark partial aggregation can reduce shuffle volume for simple aggregations.
7. Broadcast joins can avoid shuffling both sides of a join.
8. Broadcast joins are particularly useful when one side is sufficiently small.
9. Executor memory and cores must be selected according to available resources and workload.
10. Spark UI provides useful evidence about task durations and shuffle behavior.
11. Performance improvements should be validated through measurements, not assumptions.

---

## 6. Files Created

- `src/data_generation/skewed_applications_generator.py`
- `src/spark_processing/data_skew_analysis.py`
- `src/spark_processing/skew_partition_analysis.py`
- `src/spark_processing/salting_comparison.py`
- `src/spark_processing/broadcast_join_comparison.py`
- `data/test/skewed_applications.csv`

---

## 7. Module Completion Criteria

| Requirement                                     | Result    |
| ----------------------------------------------- | --------- |
| Demonstrate data skew                           | Completed |
| Analyze hot-key distribution                    | Completed |
| Implement salting                               | Completed |
| Compare before/after distribution               | Completed |
| Validate aggregation results                    | Completed |
| Inspect Spark UI stages and tasks               | Completed |
| Compare Sort Merge Join and Broadcast Hash Join | Completed |
| Confirm BroadcastHashJoin physical plan         | Completed |
| Inspect Spark configuration                     | Completed |
| Document executor memory and cores              | Completed |

**Module 7 practical experiments are complete.**
