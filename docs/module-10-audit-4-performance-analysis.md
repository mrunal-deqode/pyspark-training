# Module 10 — Audit 4: Performance Analysis

## 1. Overview

Analyzed the execution behavior of the Module 10 recruitment
analytics pipeline using physical execution plans, Spark UI,
and measured caching experiments.

Runtime:

| Configuration | Value |
|---|---|
| PySpark | 4.2.1 |
| Master | local[*] |
| Shuffle partitions | 4 |
| Default parallelism | 8 |
| Adaptive Query Execution | Enabled |

The pipeline processes 5,000 applications, 2,000 candidate
profiles, and 200 jobs.

## 2. Physical Plan and Shuffle Boundaries

### 2.1 Enrichment

The enrichment pipeline uses:

- Applications as the primary fact dataset.
- Jobs as a broadcast reference dataset.
- Candidate profiles deduplicated using `user_id`.
- Explicit left outer joins.
- Row-count and distinct application-ID validation after joins.

Physical plan evidence:

- Jobs join: `BroadcastHashJoin LeftOuter BuildRight`.
- Candidate profiles join: `BroadcastHashJoin LeftOuter BuildRight`.
- Both joins use `BroadcastExchange`.
- Candidate profile deduplication uses a window ordered by
  `user_id` and `id`.

The profile deduplication shuffle boundary is:

`Exchange hashpartitioning(user_id, 4)`

`BroadcastExchange` prepares broadcast data and is not a
shuffle exchange boundary.

Both joins preserve 5,000 application rows and 5,000 distinct
application IDs.

### 2.2 Grouped Business Summary

The grouped summary uses `groupBy(job_type)`.

Physical plan shuffle boundaries:

1. `Exchange hashpartitioning(job_type, 4)` for grouped
   aggregation.
2. `Exchange rangepartitioning(total_applications DESC, 4)`
   for the final ordering.

The aggregation uses partial and final hash aggregation.

### 2.3 Top 3 Applications Per Job

The ranking window partitions by `job_id`.

Physical plan shuffle boundary:

`Exchange hashpartitioning(job_id, 4)`

This redistributes records by job before the window ranking.

The Top 3 ranking shuffle boundary was identified in the
physical plan. Individual Spark UI stage metrics for this
specific ranking exchange were not separately identified.

The Spark UI also showed the following stages, consistent with
the candidate-profile deduplication operation:

| Metric | Stage 150 | Stage 153 |
|---|---:|---:|
| Operation | Shuffle write | Shuffle read |
| Tasks | 1 | 1 |
| Duration | 24 ms | 15 ms |
| Records | 2,000 | 2,000 |
| Shuffle data | 19.7 KiB | 19.7 KiB |
| GC time | 0 ms | 0 ms |

Stage 150 wrote the shuffle data. Stage 153 consumed it through
`AQEShuffleRead` and continued the window operation.

### 2.4 Monthly Aggregation and Running Total

The monthly aggregation groups by `application_month`.

Physical plan shuffle boundaries:

1. `Exchange hashpartitioning(application_month, 4)` for
   monthly aggregation.
2. `Exchange SinglePartition` for the global ordered running
   total window.

Spark UI observations:

| Metric | Stage 154 | Stage 156 |
|---|---:|---:|
| Operation | Shuffle write | Shuffle read |
| Tasks | 1 | 1 |
| Duration | 60 ms | 29 ms |
| Records | 25 | 25 |
| Shuffle data | 607 B | 607 B |

Stage 156 also wrote 392 B across 25 records for its next
exchange.

The global running-total window moves the 25 monthly aggregate
rows into a single partition. This is expected for a global
cumulative calculation.

## 3. Spark UI Observations

The pipeline execution showed:

- 99 completed jobs.
- 99 completed stages.
- 61 skipped stages.
- No failed jobs visible in the Jobs tab.

These counts include internal Spark jobs and validation actions,
not only the three business aggregations.

Sampled shuffle stages used one task each. The sampled stages
showed no GC time and no remote shuffle reads.

The UI metrics are observations from this local execution and
are not representative of a distributed production cluster.

The individual UI stage metrics for the grouped `job_type`
summary were not separately captured. Its shuffle boundaries
were identified from the physical plan.

## 4. Caching Experiment

The enriched DataFrame is reused by all three business
aggregations. A comparison was performed between uncached
execution and `MEMORY_AND_DISK` persistence.

Results:

| Measurement | Without Cache | With Cache |
|---|---:|---:|
| Aggregation execution | 12.016 sec | 4.534 sec |
| Cache materialization | — | 0.888 sec |
| Total measured time | 12.016 sec | 5.421 sec |

Observed total-time reduction: approximately 54.9%.

The cached execution was approximately 2.22 times faster in
this single benchmark run.

Both executions returned identical results:

- Summary rows: 3.
- Top 3 records: 600.
- Monthly rows: 25.
- Summary application total: 5,000.
- Top 3 application total: 600.
- Final monthly running total: 5,000.

Decision:

Persist the shared enriched DataFrame using `MEMORY_AND_DISK`,
materialize it once before the three aggregations, and unpersist
it after all outputs are produced.

This is a single-run local measurement on a small dataset.
It is evidence for this workload, not a universal performance
guarantee.

## 5. Data Skew and Salting Evidence

The Module 7 skew experiment was reused as the skew evidence
for this checkpoint.

Synthetic dataset:

- 100,000 application records.
- Job ID 1 contains 80,000 records (80%).
- Remaining 20,000 records are distributed over job IDs 2–200.
- Eight shuffle partitions.
- AQE disabled for the comparison.

### Baseline vs Salted Distribution

| Metric | Baseline | Salted |
|---|---:|---:|
| Hot-key records in largest partition | 80,000 | 40,000 |
| Largest partition records | 83,225 | 42,698 |
| Number of partitions | 8 | 8 |

Salting distributed the hot key across four partitions.
The distribution improved but was not perfectly balanced.

### Aggregation Timing

| Execution | Duration |
|---|---:|
| Baseline | 1.7298 sec |
| Salted | 1.2286 sec |

Observed improvement: approximately 28.98% in one run.

Both approaches returned identical aggregation results:
200 job groups, with 80,000 records for the hot key.

The baseline and salted task distributions showed reduced
maximum shuffle-read records after salting.

This demonstrates the use of salting for a deliberately skewed
key. The original recruitment applications dataset did not show
severe job-key skew.

## 6. Broadcast Join Evidence

The Module 10 enrichment physical plan confirms:

- Jobs join: `BroadcastHashJoin LeftOuter BuildRight`.
- Candidate profiles join: `BroadcastHashJoin LeftOuter BuildRight`.

The jobs reference DataFrame is explicitly broadcast.

The candidate profile DataFrame is also broadcast by Spark
in the observed physical plan after deduplication.

Broadcast joins avoid shuffle exchanges for these joins.

## 7. Performance Decisions

| Area | Decision | Evidence |
|---|---|---|
| Jobs join | Explicit broadcast | BroadcastHashJoin confirmed |
| Candidate join | Retain observed broadcast | BroadcastHashJoin confirmed |
| Profile deduplication | Retain window and 4-partition shuffle | Business-key deduplication |
| Shared enriched data | Cache with MEMORY_AND_DISK | 12.016 sec vs 5.421 sec |
| Shuffle partitions | Retain 4 | Current runtime configuration |
| Global running total | Retain single partition | Only 25 monthly rows |
| Skew handling | Use salting when hot-key skew exists | Module 7 before/after evidence |

The existing four shuffle partitions are retained. The dataset
is small, and the available measurements do not justify changing
the configuration for this pipeline.

## 8. Limitations

- Timings are local single-run measurements.
- The local Spark UI stage sample does not represent a
  distributed production cluster.
- The grouped summary's individual UI stage metrics were not
  separately captured.
- The monthly running-total window intentionally uses one
  partition because it calculates a global cumulative total.
- The Module 7 skew experiment used a deliberately skewed
  synthetic dataset, not the original 5,000-row dataset.

## 9. Validation Checklist

- [x] Runtime configuration recorded
- [x] Enrichment physical plan inspected
- [x] Explicit broadcast join confirmed
- [x] Profile deduplication shuffle identified
- [x] Grouped summary shuffle boundaries identified
- [x] Top 3 window shuffle identified and inspected in Spark UI
- [x] Monthly aggregation shuffle identified and inspected
- [x] Global running-total single-partition exchange identified
- [x] Spark UI jobs and stages inspected
- [x] Caching comparison completed
- [x] Cached and uncached outputs matched
- [x] Data skew and salting evidence documented
- [x] Performance decisions documented with measurements
