# Module 5 — Part A: Cleaning Decisions

## 1. Raw Dataset Inspection

| Dataset            | Records | Nulls | Exact Duplicates | Business-Key Duplicates |
| ------------------ | ------: | ----: | ---------------: | ----------------------: |
| Users              |    2005 |     0 |                0 |                       0 |
| Candidate Profiles |    2000 |     0 |                0 |                       0 |
| Jobs               |     200 |     0 |                0 |                       0 |
| Applications       |    5000 |     0 |                0 |                       0 |

## 2. Business Keys

| Dataset            | Business Key | Reason                        |
| ------------------ | ------------ | ----------------------------- |
| Users              | id           | Unique user identifier        |
| Candidate Profiles | user_id      | One profile per user          |
| Jobs               | id           | Unique job identifier         |
| Applications       | id           | Unique application identifier |

## 3. Null Handling Decisions

No null or empty values were found in the original datasets.

No unnecessary dropna() or fillna() operations were applied.

For the messy practice dataset:

- Missing experience was flagged.
- Missing status was replaced with Unknown for demonstration.
- Numeric experience was not filled with an invented value.

## 4. Deduplication Decisions

- Exact duplicate records were removed in the practice dataset.
- Business-key deduplication was demonstrated.
- Conflicting duplicate records require an explicit business rule.
- Production deduplication should use an authoritative timestamp or defined priority.

## 5. Business Rule Validation

All six business validations returned zero invalid records.

## 6. Built-in Functions vs Python UDF

Benchmark dataset: 102,000 records.

| Approach             | Execution Time |
| -------------------- | -------------: |
| Built-in expressions | 0.5951 seconds |
| Python UDF           | 1.6132 seconds |

The UDF took approximately 2.71 times longer in this run.

The physical execution plan showed:

- Built-in expressions executed as native Spark Project expressions.
- Python UDF execution introduced BatchEvalPython.

Conclusion: Prefer Spark built-in functions whenever they can express the required business logic.

## 7. Final Conclusion

Part A demonstrated null handling, deduplication, conditional transformations, string/date operations, UDF implementation, performance comparison and real-world recruitment dataset validation.

Original raw datasets were not modified.
