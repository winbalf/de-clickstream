#!/usr/bin/env python3
"""Consume Kafka clicks into MinIO bronze Parquet and Postgres raw.bronze_clicks."""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from io import BytesIO

import boto3
import pandas as pd
import psycopg2
from kafka import KafkaConsumer
from psycopg2.extras import execute_values


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    p.add_argument("--topic", default=os.getenv("KAFKA_TOPIC_CLICKS", "clicks.raw"))
    p.add_argument("--max-messages", type=int, default=500)
    p.add_argument("--timeout-ms", type=int, default=15000)
    p.add_argument("--minio-endpoint", default=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"))
    p.add_argument("--bucket", default=os.getenv("MINIO_BUCKET", "clickstream-lake"))
    p.add_argument("--pg-uri", default=os.getenv("PGURI"))
    args = p.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=args.timeout_ms,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    rows = []
    for msg in consumer:
        rows.append(msg.value)
        if len(rows) >= args.max_messages:
            break

    if not rows:
        print("No messages consumed; produce events first.")
        return

    df = pd.DataFrame(rows)
    df["event_ts"] = pd.to_datetime(df["event_ts"], utc=True)
    dt = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    hour = datetime.now(timezone.utc).strftime("%H")

    buf = BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)

    s3 = boto3.client(
        "s3",
        endpoint_url=args.minio_endpoint,
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    )
    key = f"bronze/clicks/dt={dt}/hour={hour}/part-00000.parquet"
    s3.upload_fileobj(buf, args.bucket, key)
    print(f"Uploaded s3://{args.bucket}/{key} ({len(df)} rows)")

    if args.pg_uri:
        conn = psycopg2.connect(args.pg_uri)
        cur = conn.cursor()
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.bronze_clicks (
                event_id TEXT PRIMARY KEY,
                user_id TEXT,
                session_id TEXT,
                campaign_id TEXT,
                page_url TEXT,
                event_type TEXT,
                event_ts TIMESTAMPTZ,
                referrer TEXT,
                user_agent TEXT
            )
            """
        )
        insert_cols = [
            "event_id", "user_id", "session_id", "campaign_id", "page_url",
            "event_type", "event_ts", "referrer", "user_agent",
        ]
        data = [tuple(x) for x in df[insert_cols].itertuples(index=False, name=None)]
        execute_values(
            cur,
            f"""
            INSERT INTO raw.bronze_clicks ({','.join(insert_cols)})
            VALUES %s
            ON CONFLICT (event_id) DO NOTHING
            """,
            data,
        )
        conn.commit()
        conn.close()
        print(f"Upserted {len(data)} rows into raw.bronze_clicks")


if __name__ == "__main__":
    main()
