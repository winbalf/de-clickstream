"""
Spark batch: bronze Parquet -> silver sessions Parquet on MinIO.

  spark-submit --packages org.apache.hadoop:hadoop-aws:3.3.4 \
    /opt/spark-jobs/silver_sessions.py --dt 2026-06-01
"""
import argparse
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import col, count, lag, lit, min, max, when
from pyspark.sql.functions import sum as spark_sum


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dt", required=True)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("silver_sessions")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    bronze = spark.read.parquet(f"s3a://clickstream-lake/bronze/clicks/dt={args.dt}/")
    w = Window.partitionBy("user_id").orderBy("event_ts")
    marked = bronze.withColumn("prev_ts", lag("event_ts").over(w)).withColumn(
        "new_session",
        when(col("prev_ts").isNull(), lit(1))
        .when((col("event_ts").cast("long") - col("prev_ts").cast("long")) > 30 * 60, lit(1))
        .otherwise(lit(0)),
    )
    w2 = Window.partitionBy("user_id").orderBy("event_ts").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    with_sid = marked.withColumn("session_seq", spark_sum("new_session").over(w2)).withColumn(
        "session_id", col("user_id").concat(lit("_")).concat(col("session_seq").cast("string"))
    )

    silver = (
        with_sid.groupBy("session_id", "user_id")
        .agg(
            min("event_ts").alias("session_start"),
            max("event_ts").alias("session_end"),
            count("event_id").alias("page_views"),
        )
        .withColumn("is_bounce", col("page_views") == 1)
    )

    silver.write.mode("overwrite").parquet(f"s3a://clickstream-lake/silver/sessions/dt={args.dt}/")
    print(f"Wrote silver sessions for dt={args.dt}")


if __name__ == "__main__":
    main()
