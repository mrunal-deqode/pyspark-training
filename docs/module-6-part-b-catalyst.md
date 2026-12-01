# Module 6 — Part B: Catalyst Optimizer

## Recruitment Analytics Pipeline

Operation:

- Filter applications with years_of_experience >= 5.
- Select candidate_id, job_id, years_of_experience and status.
- Group by status and calculate counts.

## Four Catalyst Phases

### 1. Parsed Logical Plan

- Query structure is parsed.
- Column references are not fully resolved.

### 2. Analyzed Logical Plan

- Column references are resolved.
- Data types are identified.
- status is string.
- count is bigint.

### 3. Optimized Logical Plan

Observed optimizations:

- Predicate pushdown: Filter condition moved closer to the CSV scan.
- Column pruning: Only years_of_experience and status are read.
- Expression simplification: cast(5 as double) becomes 5.0.
- Null filtering: isnotnull(years_of_experience) added.

### 4. Physical Plan

Observed operators:

- FileScan CSV
- Filter
- Project
- Partial HashAggregate
- Exchange hashpartitioning(status, 4)
- Final HashAggregate

## Key Learning

Catalyst converts a parsed query into an analyzed and optimized logical plan,
then selects physical operators for execution.

The optimizer reduces unnecessary data processing through predicate
pushdown, column pruning and expression simplification.

## Narrow vs Wide Transformations

### Pipeline A: Narrow

Operations:

- Filter applications where years_of_experience >= 5.
- Select candidate_id, job_id and status.

Observed result: 2,919 applications.

Physical plan:

- FileScan CSV
- Filter
- Project

Exchange operators: 0.

Observation:
Filter and select are narrow transformations. They do not require
redistributing records between partitions.

### Pipeline B: Wide

Operation:

- Filter applications where years_of_experience >= 5.
- Group by status and calculate counts.

Observed result: 6 status categories, 2,919 total applications.

Physical plan:

- FileScan CSV
- Filter
- Project
- Partial HashAggregate
- Exchange hashpartitioning(status, 4)
- Final HashAggregate

Exchange operators: 1.

Observation:
GroupBy is a wide transformation because records with the same
grouping key must be brought together.

### Key Learning

Narrow transformations can be pipelined within a stage.
Wide transformations introduce shuffle boundaries and generally
create new stages.

## Spark UI — Stage 8 Inspection

Application: RecruitmentAnalytics

### Observed Stage Details

| Metric            |       Value |
| ----------------- | ----------: |
| Stage ID          |           8 |
| Associated Job ID |           8 |
| Duration          | 0.3 seconds |
| Completed Tasks   |           1 |
| Input Records     |       2,919 |
| Input Size        |   293.5 KiB |
| Shuffle Write     |        59 B |
| Shuffle Records   |           1 |

### DAG Observations

The DAG displayed:

- FileScanRDD
- MapPartitionsRDD
- WholeStageCodegen
- Exchange

### Key Learning

- Spark UI provides actual execution details, not just the planned physical operators.
- WholeStageCodegen combines supported operators into generated code.
- Exchange represents a shuffle boundary.
- Task counts depend on the number of partitions processed by a stage.

## Spark UI — Shuffle Stage Inspection

### Stage 10

- Associated Job ID: 9
- Duration: 96 ms
- Completed tasks: 1
- Shuffle read: 59 B
- Shuffle records: 1
- DAG includes ShuffledRowRDD and WholeStageCodegen.

Observation:
The stage consumes previously shuffled data.

### Stage 13

- Associated Job ID: 11
- Duration: 51 ms
- Completed tasks: 1
- Shuffle read: 265 B
- Shuffle records: 6
- DAG includes AQEShuffleRead and WholeStageCodegen.

Observation:
The stage reads six shuffled records, corresponding to six status categories.
Adaptive Query Execution is visible through AQEShuffleRead.

### Key Learning

- Shuffle write from an upstream stage becomes shuffle read for downstream work.
- Shuffle boundaries separate stages.
- AQE can optimize shuffle execution using runtime information.
- Task counts depend on the partitions actually processed.

## Tungsten Execution Engine — Whole-Stage Code Generation

### Experiment

Recruitment Analytics pipeline:

- Filter applications with at least 5 years of experience.
- Select candidate_id, years_of_experience and status.
- Create experience_level using conditional expressions.

### Physical Plan

- FileScan CSV
- Filter
- Project

Observed: One WholeStageCodegen subtree.

Both Filter and Project were included in the same generated code stage.

### Generated Java Code Observations

1. GeneratedIteratorForCodegenStage1:
   Spark generated an iterator for the execution stage.

2. processNext():
   Processes input records through the generated pipeline.

3. Filter condition:
   Implements years_of_experience >= 5.

4. CASE WHEN:
   Implements experience-level classification.

5. UnsafeRowWriter:
   Constructs Spark's internal output rows.

6. Null handling:
   Generated code explicitly checks nullable values.

### Actual Results

| Experience Level | Records |
| ---------------- | ------: |
| Mid-Level        |   2,084 |
| Senior           |     835 |
| Junior           |       0 |
| Total            |   2,919 |

Junior records are absent because the initial filter excludes
applications with fewer than five years of experience.

### Key Learning

Whole-stage code generation combines supported physical operators
into generated Java code, reducing operator execution overhead.

The experiment demonstrates code generation and internal row
processing. It does not independently benchmark off-heap memory usage.
