# Module 6 — Part A: Explain Plan Analysis

## Pipeline 1: Applications Grouped by Job

- Operation: groupBy(job_id).count()
- Exchange: hashpartitioning(job_id, 4)
- Reason: Combines partial counts from different partitions.
- Optimization: Partial aggregation before shuffle.
- Column pruning: Only job_id is read.

## Pipeline 2: Applications Joined with Jobs

- Operation: Inner join applications and jobs.
- Join strategy: BroadcastHashJoin.
- Exchange: BroadcastExchange.
- Reason: Broadcasts the smaller jobs dataset for the join.
- Optimization: Spark reads only required columns and filters null join keys.

## Pipeline 3: Candidate Application Counts

- Operation: groupBy(candidate_id).count().filter(count >= 2)
- Exchange: hashpartitioning(candidate_id, 4).
- Reason: Combines partial counts for each candidate.
- Optimization: Partial aggregation before shuffle.
- Filter: Applied after final aggregation because it depends on count.

## Key Learning

- Exchange indicates data redistribution.
- GroupBy commonly introduces hash-partitioning exchanges.
- Broadcast joins distribute one side of a join instead of shuffling both sides.
- Partial aggregation can reduce shuffle volume.
- Column pruning avoids reading unnecessary columns.

## Caching Experiment

Dataset: Applications (5,000 records)

Three actions were performed:

1. Count total applications.
2. Count applications grouped by status.
3. Count applications grouped by candidate_id.

### Measured Results

| Approach      | Execution Time |
| ------------- | -------------: |
| Without cache | 2.4908 seconds |
| With cache    | 1.3443 seconds |

Time saved: 1.1465 seconds.

Execution time reduction: approximately 46.03%.

Speed improvement: approximately 1.85x.

### Observation

Caching improved performance in this experiment because the same
Applications DataFrame was reused across three actions.

The first action materialized the cached DataFrame. Subsequent actions
reused the cached data.

The cache was released using unpersist() after the experiment.

### Decision

Caching is useful for DataFrames reused across multiple downstream
operations. However, it should be evaluated using actual measurements
because caching also consumes memory and has materialization overhead.

## Shuffle Partition Experiment

Dataset: Applications (5,000 records)

Operation: groupBy("status").count()

AQE was temporarily disabled to observe the configured shuffle partition count.

### Measured Results

| Shuffle Partitions | Execution Time |
| -----------------: | -------------: |
|                  4 | 1.2907 seconds |
|                 20 | 0.4509 seconds |
|                200 | 1.5547 seconds |

All three configurations returned 6 status categories.

### Observations

- The Exchange operator reflected the configured partition count.
- 20 partitions performed best in this single experiment.
- 200 partitions introduced additional overhead for this small dataset.
- Four partitions were slower than 20 in this run.
- Execution timings can vary due to JVM warm-up, caching and scheduling overhead.

### Recommendation

For the current 5,000-row recruitment dataset, 20 shuffle partitions
is a reasonable experimental choice.

However, this is not a universal optimum. Repeated measurements and
larger datasets are required before finalizing a production setting.

AQE was disabled only for this experiment. It should be evaluated
separately for normal Spark execution.
