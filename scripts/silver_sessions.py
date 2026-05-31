#!/usr/bin/env python3
"""Build session facts from bronze clicks (30-min gap rule)."""
from __future__ import annotations

import argparse
import os
from io import BytesIO

import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values


SESSION_GAP_MINUTES = 30


def sessionize(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["user_id", "event_ts"])
    gap = pd.Timedelta(minutes=SESSION_GAP_MINUTES)
    df["prev_ts"] = df.groupby("user_id")["event_ts"].shift(1)
    df["new_session"] = df["prev_ts"].isna() | (df["event_ts"] - df["prev_ts"] > gap)
    df["session_seq"] = df.groupby("user_id")["new_session"].cumsum()
    df["derived_session_id"] = df["user_id"] + "_" + df["session_seq"].astype(str)

    agg = (
        df.groupby("derived_session_id", as_index=False)
        .agg(
            user_id=("user_id", "first"),
            session_start=("event_ts", "min"),
            session_end=("event_ts", "max"),
            page_views=("event_id", "count"),
        )
    )
    agg["is_bounce"] = agg["page_views"] == 1
    agg.rename(columns={"derived_session_id": "session_id"}, inplace=True)
    return agg


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--pg-uri", default=os.getenv("PGURI"))
    p.add_argument("--minio-endpoint", default=os.getenv("MINIO_ENDPOINT", "http://localhost:9000"))
    p.add_argument("--bucket", default=os.getenv("MINIO_BUCKET", "clickstream-lake"))
    args = p.parse_args()

    if not args.pg_uri:
        raise SystemExit("PGURI required")

    conn = psycopg2.connect(args.pg_uri)
    bronze = pd.read_sql("SELECT * FROM raw.bronze_clicks", conn)
    if bronze.empty:
        print("No bronze rows")
        return

    bronze["event_ts"] = pd.to_datetime(bronze["event_ts"], utc=True)
    silver = sessionize(bronze)

    buf = BytesIO()
    silver.to_parquet(buf, index=False)
    buf.seek(0)
    s3 = boto3.client(
        "s3",
        endpoint_url=args.minio_endpoint,
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
    )
    key = "silver/sessions/sessions.parquet"
    s3.upload_fileobj(buf, args.bucket, key)
    print(f"Uploaded s3://{args.bucket}/{key}")

    cur = conn.cursor()
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS raw.silver_sessions (
            session_id TEXT PRIMARY KEY,
            user_id TEXT NOT NULL,
            session_start TIMESTAMPTZ NOT NULL,
            session_end TIMESTAMPTZ NOT NULL,
            page_views INTEGER NOT NULL,
            is_bounce BOOLEAN NOT NULL
        )
        """
    )
    cur.execute("TRUNCATE TABLE raw.silver_sessions")
    cols = ["session_id", "user_id", "session_start", "session_end", "page_views", "is_bounce"]
    rows = [tuple(r) for r in silver[cols].itertuples(index=False, name=None)]
    execute_values(
        cur,
        f"INSERT INTO raw.silver_sessions ({','.join(cols)}) VALUES %s",
        rows,
    )
    conn.commit()
    conn.close()
    print(f"Loaded {len(silver)} sessions")


if __name__ == "__main__":
    main()
