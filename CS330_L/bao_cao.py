"""Xuất bản trình diễn ngoại tuyến từ dữ liệu CS330 đã xử lý."""
import argparse
import json
from pathlib import Path

from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import SparkSession, functions as F

KEYS = ["student_id", "section_id"]
FEATURES = ["days", "seconds", "resources", "on_time_rate", "days_change"]


def evaluate(rows, field):
    tp = sum(r[field] >= 0.5 and r.label == 1 for r in rows)
    predicted = sum(r[field] >= 0.5 for r in rows)
    actual = sum(r.label == 1 for r in rows)
    return {
        "precision": tp / predicted if predicted else 0,
        "recall": tp / actual if actual else 0,
        "f1": 2 * tp / (predicted + actual) if predicted + actual else 0,
        "tp": tp, "predicted": predicted, "actual": actual,
    }


def predict(spark, root, weekly):
    outcome = spark.read.csv(
        f"{root}/raw/outcome.csv", header=True,
        schema="student_id STRING, section_id STRING, final_score DOUBLE",
    )
    labels = outcome.where(F.col("final_score").between(0, 10)).select(
        *KEYS, (F.col("final_score") < 4).cast("double").alias("label")
    )
    first_six = weekly.where(F.col("week_no").between(1, 6))
    features = first_six.groupBy(*KEYS).agg(
        F.sum("active_days").alias("days"),
        F.sum("total_duration_sec").alias("seconds"),
        F.sum("distinct_resources").alias("resources"),
        F.sum("due_count").alias("due"),
        F.sum("on_time_count").alias("timely"),
        F.sum(F.when(F.col("week_no") <= 3, -F.col("active_days"))
              .otherwise(F.col("active_days"))).alias("days_change"),
        F.max(F.when((F.col("week_no") == 6) &
                     (F.col("alert_status") == "CAN_HO_TRO"), 1.0)
              .otherwise(0.0)).alias("baseline"),
    ).withColumn("on_time_rate", F.when(F.col("due") > 0, F.col("timely") / F.col("due"))
                 .otherwise(0.0))

    # Mọi lớp của cùng một sinh viên đều thuộc cùng một tập.
    dataset = features.join(labels, KEYS).withColumn(
        "fold", F.pmod(F.xxhash64("student_id"), F.lit(5))
    )
    vectors = VectorAssembler(inputCols=FEATURES, outputCol="features").transform(dataset).cache()
    train = vectors.where("fold <> 0")
    test = vectors.where("fold = 0")
    train_count = train.count()
    model = LogisticRegression(maxIter=30, regParam=0.01).fit(train)
    scored = model.transform(test).select(
        *KEYS, "label", "baseline", vector_to_array("probability")[1].alias("risk")
    ).cache()
    rows = scored.orderBy(F.desc("risk"), *KEYS).collect()
    if not rows or len({r.label for r in rows}) < 2:
        raise ValueError("Tập test cần đủ hai nhóm điểm để tính PR-AUC.")
    scores = {}
    for field in ("baseline", "risk"):
        scores[field] = evaluate(rows, field)
        scores[field]["auc"] = BinaryClassificationEvaluator(
            rawPredictionCol=field, metricName="areaUnderPR", numBins=0
        ).evaluate(scored)
    print(f"Train: {train_count} | Test: {len(rows)}", scores, flush=True)
    return {"train": train_count, "test": [r.asDict() for r in rows], "scores": scores}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default="hdfs://localhost:9000/cs330/lms_l")
    parser.add_argument("--output", type=Path, default=Path("BaoCao_LMS.html"))
    args = parser.parse_args()
    root = args.root.rstrip("/")
    spark = (SparkSession.builder.master("local[2]").appName("CS330 - Du bao tuan 6")
             .config("spark.sql.shuffle.partitions", "64").getOrCreate())
    try:
        counts = {r.status: r["count"] for r in spark.read.parquet(
            f"{root}/clean/lms_classified").groupBy("status").count().collect()}
        weekly = spark.read.parquet(f"{root}/serving/weekly_kpi").cache()
        if weekly.count() != 1200000:
            raise ValueError("Kiểm tra lại bảng KPI mức L, cần 1.200.000 dòng.")
        print("Dang huan luyen voi KPI tuan 1-6...", flush=True)
        report = predict(spark, root, weekly)
        # Nén từng lớp độc lập để trình duyệt chỉ mở lớp đang xem.
        import base64
        import gzip
        report["classes"] = {}
        compact = weekly.select(
            "section_id", "student_id", "week_no", "active_days", "distinct_resources",
            "total_duration_sec", "on_time_count", "due_count", "alert_status"
        ).orderBy("section_id", "student_id", "week_no")
        import itertools
        for section, group in itertools.groupby(compact.toLocalIterator(), key=lambda r: r.section_id):
            rows = [[r.student_id, section, *r[2:]] for r in group]
            content = json.dumps(rows, separators=(",", ":")).encode()
            report["classes"][section] = base64.b64encode(gzip.compress(content, compresslevel=2)).decode()
        report["kpi_count"] = 1200000
        report["counts"] = counts
        report["source"] = "HDFS" if root.startswith("hdfs://") else "Bộ tái tạo · seed 42 · Spark local"
        template = Path(__file__).with_name("mau.html").read_text(encoding="utf-8")
        payload = json.dumps(report, ensure_ascii=False).replace("<", r"\u003c")
        output = args.output
        temp = output.with_suffix(".html.tmp")
        temp.write_text(template.replace("__REPORT__", payload), encoding="utf-8")
        temp.replace(output)
        print("Da tao:", output.resolve())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
