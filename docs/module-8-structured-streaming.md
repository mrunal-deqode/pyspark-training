# Module 8 – Structured Streaming

## 1. Introduction

In the previous modules, we worked with batch processing. In batch processing, we already have the data available, and Spark processes it.

But in real applications, data keeps arriving continuously. For example, candidates may apply for jobs throughout the day.

Structured Streaming helps us process this continuously arriving data using the same DataFrame concepts we already know.

In this module, I learned how to read new CSV files as they arrive, process them, and display the results using different output modes and triggers.

## 2. Unbounded Table Model

In streaming, data does not have a fixed ending. New records keep getting added.

We can understand it like this:

- Batch processing works with data that is already available.
- Streaming processing works with data that keeps arriving.

The main difference in PySpark is:

- `spark.read` is used for batch processing.
- `spark.readStream` is used for streaming.

We can still use familiar operations such as `select`, `filter`, `groupBy`, and `count`.

## 3. Streaming Sources

A streaming source is where Spark receives data from.

Some common sources are:

- Files such as CSV and JSON.
- Kafka.
- Socket connections.

For this module, I used CSV files as the streaming source.

I created an input folder and placed new CSV files inside it. Spark automatically detected and processed the new files.

One important thing I learned is that a streaming CSV source needs an explicitly defined schema.

## 4. Streaming Sinks

A sink is where Spark sends the processed results.

For our practical work, I used the console sink to display the output directly in the terminal.

Example:

```python
query = streaming_df.writeStream \
    .format("console") \
    .start()
```

### Output Modes

I tested all three output modes.

**Append Mode**

Append mode displays only newly added rows. For windowed aggregations, results are displayed after the window is finalized.

**Complete Mode**

Complete mode displays the entire result table after every trigger.

**Update Mode**

Update mode displays only the rows that have changed since the previous trigger.

### What I observed

I used the same type of windowed aggregation to understand the difference.

- Complete mode displayed the complete aggregation table.
- Update mode displayed only changed groups.
- Append mode displayed the final results after the watermark allowed the window to close.

## 5. Windowed Aggregation

A window helps us group streaming records based on time.

For example, we can calculate how many applications each job receives in every one-minute window.

I used the `created_at` column as the event-time column and grouped records using a one-minute window.

The aggregation was based on:

- Event time (`created_at`)
- Job ID (`job_id`)
- Application count

### Observed Result

For the first window, the output was:

| Job ID | Application Count |
|---|---:|
| 1 | 2 |
| 2 | 2 |
| 3 | 1 |

After adding more records, the counts were updated. I also tested how the same aggregation behaves with Append, Complete, and Update modes.

## 6. Triggers

A trigger controls when Spark processes the available streaming data.

I tested three trigger behaviours.

**Default Trigger**

When we do not specify a trigger, Spark processes available data as quickly as possible.

I tested this by starting the streaming job without calling `.trigger()`. Spark processed the three records from my test CSV file.

**Processing Time Trigger**

We can specify a fixed interval.

```python
.trigger(processingTime="5 seconds")
```

I used a five-second interval. Spark checked for and processed new data during the running query.

**Once / Available Now**

The module introduces the once trigger for processing available data and stopping.

In my Spark 4.2.1 environment, I used:

```python
.trigger(availableNow=True)
```

It processed the available files and stopped automatically.

## 7. Watermarking

Watermarking is used to handle late-arriving data and control how much state Spark needs to maintain.

In a streaming aggregation, Spark may need to remember previous records to update the results. Keeping all this information forever would require more and more memory.

A watermark helps Spark decide when older event-time data is too late to be included.

I used a two-minute watermark:

```python
.withWatermark("created_at", "2 minutes")
```

### Watermark Practical Test

I performed the test in three steps:

1. Added three normal records with event times around 10:00.
2. Added two newer records around 10:05 to move the event-time progress forward.
3. Added one deliberately late record with an event time around 10:00.

### Actual Observation

In the third batch, Spark reported:

- Input rows: 1
- Rows dropped by watermark: 1
- Rows updated: 0

This confirmed that Spark dropped the deliberately late record.

## 8. Project Application

For our Recruitment Analytics project, streaming can help us process new job applications as they arrive.

For this learning module, I kept the streaming work separate from the existing FastAPI project.

I used CSV files to simulate new application data instead of connecting the streaming job directly to the application database.

This allowed me to understand the streaming concepts without changing the existing project.

## 9. Important Things I Learned

- Difference between batch and streaming DataFrames.
- How to use `readStream` to read continuously arriving files.
- How to write streaming results using `writeStream`.
- Difference between Append, Complete, and Update modes.
- How time-based window aggregation works.
- How triggers control streaming execution.
- Why watermarking is needed.
- How Spark handles records that arrive too late.

## 10. Module Completion

I completed the practical exercises for this module.

- [x] Read new CSV files without restarting the streaming job.
- [x] Perform window-based aggregation.
- [x] Test Append, Complete, and Update output modes.
- [x] Test default, fixed-interval, and available-now triggers.
- [x] Apply watermarking.
- [x] Verify late-record handling using Spark's dropped-row metric.

## Conclusion

This module helped me understand how Spark handles continuously arriving data.

I also got practical experience with streaming sources, sinks, window aggregation, triggers, and watermarks.

The most important learning was understanding how output modes and watermarks work together when processing streaming aggregations.
