from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)


USERS_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("role", StringType(), True),
    StructField("full_name", StringType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("created_at", TimestampType(), True),
])


CANDIDATE_PROFILES_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("user_id", IntegerType(), True),
    StructField("address", StringType(), True),
    StructField("education", StringType(), True),
    StructField("experience", StringType(), True),
    StructField("skills", StringType(), True),
])


JOBS_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("title", StringType(), True),
    StructField("job_type", StringType(), True),
    StructField("location", StringType(), True),
    StructField("min_experience_years", IntegerType(), True),
    StructField("max_experience_years", IntegerType(), True),
    StructField("salary_min", LongType(), True),
    StructField("salary_max", LongType(), True),
    StructField("status", StringType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("created_by", IntegerType(), True),
    StructField("created_at", TimestampType(), True),
    StructField("deadline", DateType(), True),
])


APPLICATIONS_SCHEMA = StructType([
    StructField("id", IntegerType(), True),
    StructField("candidate_id", IntegerType(), True),
    StructField("job_id", IntegerType(), True),
    StructField("years_of_experience", DoubleType(), True),
    StructField("status", StringType(), True),
    StructField("is_active", BooleanType(), True),
    StructField("created_at", TimestampType(), True),
])
