from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F

from clean_lms import CLASSIFIED_PATH, ENROLLMENT_SCHEMA, HDFS_ROOT, RAW_DIR


WEEKLY_KPI_PATH = f"{HDFS_ROOT}/serving/weekly_kpi"

ASSIGNMENT_SCHEMA = """
    section_id STRING,
    assignment_id STRING,
    due_time TIMESTAMP
"""

SUBMISSION_SCHEMA = """
    student_id STRING,
    assignment_id STRING,
    submitted_time TIMESTAMP,
    score DOUBLE
"""

WEEKLY_SQL = """
WITH offsets AS (
    SELECT explode(sequence(0, 11)) AS week_offset
),
weeks AS (
    SELECT
        week_offset + 1 AS week_no,
        date_add(DATE '2026-12-07', 7 * week_offset) AS start_date
    FROM offsets
),
calendar AS (
    SELECT
        week_no,
        to_utc_timestamp(CAST(start_date AS TIMESTAMP), 'Asia/Ho_Chi_Minh')
            AS week_start,
        to_utc_timestamp(
            CAST(date_add(start_date, 7) AS TIMESTAMP), 'Asia/Ho_Chi_Minh'
        ) AS week_end
    FROM weeks
),
student_weeks AS (
    SELECT DISTINCT e.student_id, e.section_id, w.week_no
    FROM enrollments e
    JOIN calendar w
      ON e.enroll_time < w.week_end
     AND (e.withdraw_time IS NULL OR e.withdraw_time > w.week_start)
),
activity AS (
    SELECT
        l.student_id,
        l.section_id,
        w.week_no,
        COUNT(DISTINCT to_date(from_utc_timestamp(
            l.event_time, 'Asia/Ho_Chi_Minh'
        ))) AS active_days,
        COUNT(DISTINCT l.resource_id) AS distinct_resources,
        SUM(l.duration_sec) AS total_duration_sec
    FROM valid_lms l
    JOIN calendar w
      ON l.event_time >= w.week_start AND l.event_time < w.week_end
    GROUP BY l.student_id, l.section_id, w.week_no
),
due_assignments AS (
    SELECT DISTINCT
        e.student_id, e.section_id, w.week_no,
        a.assignment_id, a.due_time, e.enroll_time
    FROM assignments a
    JOIN calendar w
      ON a.due_time >= w.week_start AND a.due_time < w.week_end
    JOIN enrollments e
      ON e.section_id = a.section_id
     AND a.due_time >= e.enroll_time
     AND (e.withdraw_time IS NULL OR a.due_time < e.withdraw_time)
),
submission_metrics AS (
    SELECT
        d.student_id,
        d.section_id,
        d.week_no,
        COUNT(DISTINCT d.assignment_id) AS due_count,
        COUNT(DISTINCT CASE
            WHEN s.assignment_id IS NOT NULL THEN d.assignment_id
        END) AS on_time_count
    FROM due_assignments d
    LEFT JOIN valid_submissions s
      ON s.student_id = d.student_id
     AND s.assignment_id = d.assignment_id
     AND s.submitted_time >= d.enroll_time
     AND s.submitted_time <= d.due_time
    GROUP BY d.student_id, d.section_id, d.week_no
)
SELECT
    sw.student_id,
    sw.section_id,
    sw.week_no,
    COALESCE(a.active_days, 0) AS active_days,
    COALESCE(a.distinct_resources, 0) AS distinct_resources,
    COALESCE(a.total_duration_sec, 0) AS total_duration_sec,
    COALESCE(s.due_count, 0) AS due_count,
    COALESCE(s.on_time_count, 0) AS on_time_count,
    CASE WHEN s.due_count > 0
         THEN CAST(s.on_time_count AS DOUBLE) / s.due_count
    END AS on_time_ratio
FROM student_weeks sw
LEFT JOIN activity a USING (student_id, section_id, week_no)
LEFT JOIN submission_metrics s USING (student_id, section_id, week_no)
"""


def add_weekly_alerts(metrics):
    by_student_and_class = Window.partitionBy(
        "student_id", "section_id"
    ).orderBy("week_no")

    assessment = metrics.withColumn(
        "low_this_week",
        F.col("on_time_ratio").isNotNull()
        & (F.col("active_days") < 2)
        & (F.col("on_time_ratio") < 0.5),
    )

    assessment = (
        assessment
        .withColumn("previous_week", F.lag("week_no").over(by_student_and_class))
        .withColumn(
            "low_previous_week",
            F.lag("low_this_week").over(by_student_and_class),
        )
    )

    return assessment.withColumn(
        "alert_status",
        F.when(F.col("on_time_ratio").isNull(), "NA")
        .when(
            (F.col("previous_week") == F.col("week_no") - 1)
            & F.col("low_previous_week")
            & F.col("low_this_week"),
            "CAN_HO_TRO",
        )
        .otherwise("KHONG_CANH_BAO"),
    )


def main():
    spark = (
        SparkSession.builder
        .appName("CS330 - Weekly LMS Metrics")
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )

    try:
        events = spark.read.parquet(CLASSIFIED_PATH)
        enrollments = spark.read.csv(
            f"{RAW_DIR}/enrollment.csv", header=True, schema=ENROLLMENT_SCHEMA
        )
        assignments = spark.read.csv(
            f"{RAW_DIR}/assignment.csv", header=True, schema=ASSIGNMENT_SCHEMA
        )
        submissions = spark.read.csv(
            f"{RAW_DIR}/submission.csv", header=True, schema=SUBMISSION_SCHEMA
        )

        events.filter(F.col("status") == "VALID").createOrReplaceTempView("valid_lms")
        enrollments.createOrReplaceTempView("enrollments")
        assignments.createOrReplaceTempView("assignments")
        submissions.filter(F.col("score").between(0, 10)).createOrReplaceTempView(
            "valid_submissions"
        )

        weekly_alerts = add_weekly_alerts(spark.sql(WEEKLY_SQL))
        weekly_alerts.write.mode("overwrite").parquet(WEEKLY_KPI_PATH)
        print(f"Da ghi Parquet: {WEEKLY_KPI_PATH}")

        saved_kpi = spark.read.parquet(WEEKLY_KPI_PATH)
        print(f"So dong KPI: {saved_kpi.count()}")
        saved_kpi.groupBy("week_no").count().orderBy("week_no").show(12)
        saved_kpi.groupBy("alert_status").count().orderBy("alert_status").show()

        saved_kpi.select(
            "student_id", "section_id", "week_no", "active_days",
            "due_count", "on_time_ratio", "alert_status",
        ).orderBy("student_id", "section_id", "week_no").show(12, truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
