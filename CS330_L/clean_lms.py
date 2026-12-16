import os
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


HDFS_ROOT = os.environ.get("LMS_ROOT", "hdfs://localhost:9000/cs330/lms_l")
RAW_DIR = f"{HDFS_ROOT}/raw"
CLASSIFIED_PATH = f"{HDFS_ROOT}/clean/lms_classified"

LMS_SCHEMA = """
    event_id STRING,
    student_id STRING,
    section_id STRING,
    event_time TIMESTAMP,
    ingest_time TIMESTAMP,
    event_type STRING,
    resource_id STRING,
    duration_sec INT
"""

ENROLLMENT_SCHEMA = """
    student_id STRING,
    section_id STRING,
    enroll_time TIMESTAMP,
    withdraw_time TIMESTAMP
"""


def classify_events(events, enrollments):
    periods = enrollments.groupBy("student_id", "section_id").agg(
        F.collect_list(
            F.struct("enroll_time", "withdraw_time")
        ).alias("_enrollment_periods")
    )
    joined = events.join(
        F.broadcast(periods), ["student_id", "section_id"], "left"
    )

    active_enrollment = F.coalesce(
        F.exists(
            F.col("_enrollment_periods"),
            lambda period: (
                (F.col("event_time") >= period["enroll_time"])
                & (
                    period["withdraw_time"].isNull()
                    | (F.col("event_time") < period["withdraw_time"])
                )
            ),
        ),
        F.lit(False),
    )

    checked = joined.withColumn(
        "reason",
        F.when(
            F.col("event_id").isNull()
            | F.col("student_id").isNull()
            | F.col("section_id").isNull(),
            "MISSING_KEY",
        )
        .when(
            F.col("event_time").isNull() | F.col("ingest_time").isNull(),
            "INVALID_TIMESTAMP",
        )
        .when(
            F.col("duration_sec").isNull() | (F.col("duration_sec") < 0),
            "INVALID_DURATION",
        )
        .when(~active_enrollment, "NO_ACTIVE_ENROLLMENT"),
    )

    duplicate_window = Window.partitionBy("event_id", "reason").orderBy(
        "ingest_time",
        "event_time",
        "student_id",
        "section_id",
        "event_type",
        "resource_id",
        "duration_sec",
    )

    return (
        checked.withColumn("_rank", F.row_number().over(duplicate_window))
        .withColumn(
            "status",
            F.when(F.col("reason").isNotNull(), "ERROR")
            .when(F.col("_rank") > 1, "DUPLICATE")
            .otherwise("VALID"),
        )
        .withColumn(
            "reason",
            F.when(F.col("status") == "DUPLICATE", "DUPLICATE_EVENT_ID")
            .otherwise(F.col("reason")),
        )
        .drop("_enrollment_periods", "_rank")
    )


def main():
    spark = (
        SparkSession.builder
        .appName("CS330 - Clean LMS Events")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "64")
        .getOrCreate()
    )

    try:
        events = spark.read.csv(
            f"{RAW_DIR}/lms.csv", header=True, schema=LMS_SCHEMA
        )
        enrollments = spark.read.csv(
            f"{RAW_DIR}/enrollment.csv", header=True, schema=ENROLLMENT_SCHEMA
        )
        result = classify_events(events, enrollments)

        input_count = events.count()
        result.write.mode("overwrite").partitionBy("status").parquet(CLASSIFIED_PATH)
        result = spark.read.parquet(CLASSIFIED_PATH)
        counts = {
            row["status"]: row["count"]
            for row in result.groupBy("status").count().collect()
        }

        print(f"Input:     {input_count}")
        print(f"Valid:     {counts.get('VALID', 0)}")
        print(f"Error:     {counts.get('ERROR', 0)}")
        print(f"Duplicate: {counts.get('DUPLICATE', 0)}")
        if input_count != sum(counts.values()):
            raise ValueError("Input count does not match classified count.")
        print("Reconciliation: PASS")


        print(f"Da ghi Parquet: {CLASSIFIED_PATH}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
