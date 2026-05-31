"""
Spark Structured Streaming: Kafka clicks.raw -> MinIO bronze Parquet.

Submit (from spark container):
  spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4 \
    /opt/spark-jobs/bronze_clicks_stream.py
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, date_format, from_json
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
    TimestampType,
)

schema = StructType(
    [
        StructField("event_id", StringType()),
        StructField("user_id", StringType()),
        StructField("session_id", StringType()),
        StructField("campaign_id", StringType()),
        StructField("page_url", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", StringType()),
        StructField("referrer", StringType()),
        StructField("user_agent", StringType()),
    ]
)


def main() -> None:
    spark = (
        SparkSession.builder.appName("bronze_clicks_stream")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "clicks.raw")
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = (
        kafka.select(from_json(col("value").cast("string"), schema).alias("e"))
        .select("e.*")
        .withColumn("event_ts", col("event_ts").cast(TimestampType()))
        .withColumn("ingest_ts", current_timestamp())
        .withColumn("dt", date_format(col("event_ts"), "yyyy-MM-dd"))
        .withColumn("hour", date_format(col("event_ts"), "HH"))
    )

    query = (
        parsed.writeStream.format("parquet")
        .option("path", "s3a://clickstream-lake/bronze/clicks/")
        .option("checkpointLocation", "/opt/checkpoints/bronze_clicks")
        .partitionBy("dt", "hour")
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
