#!/usr/bin/env python3
"""Load campaign dimension CSV to MinIO and Postgres raw.dim_campaigns."""
from __future__ import annotations

import argparse
import os
from io import BytesIO

import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--csv", default="samples/campaigns.csv")
    p.add_argument("--minio-endpoint", default=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"))
    p.add_argument("--bucket", default=os.getenv("MINIO_BUCKET", "clickstream-lake"))
    p.add_argument("--pg-uri", default=os.getenv("PGURI"))
    args = p.parse_args()

    df = pd.read_csv(args.csv)
    buf = BytesIO()
    df.to_parquet(buf, index=False)
    buf.seek(0)

    s3 = boto3.client(
        "s3",
        endpoint_url=args.minio_endpoint,
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    )
    key = "dim/campaigns/campaigns.parquet"
    s3.upload_fileobj(buf, args.bucket, key)
    print(f"Uploaded s3://{args.bucket}/{key}")

    if args.pg_uri:
        conn = psycopg2.connect(args.pg_uri)
        cur = conn.cursor()
        cur.execute("CREATE SCHEMA IF NOT EXISTS raw")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS raw.dim_campaigns (
                campaign_id TEXT PRIMARY KEY,
                campaign_name TEXT,
                channel TEXT,
                start_date DATE,
                budget_usd NUMERIC
            )
            """
        )
        cur.execute("TRUNCATE TABLE raw.dim_campaigns")
        cols = ["campaign_id", "campaign_name", "channel", "start_date", "budget_usd"]
        rows = [tuple(r) for r in df[cols].itertuples(index=False, name=None)]
        execute_values(
            cur,
            f"INSERT INTO raw.dim_campaigns ({','.join(cols)}) VALUES %s",
            rows,
        )
        conn.commit()
        conn.close()
        print("Loaded raw.dim_campaigns in Postgres")


if __name__ == "__main__":
    main()
