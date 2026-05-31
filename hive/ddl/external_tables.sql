-- Hive external tables over MinIO (run when Hive/Trino is available)
CREATE DATABASE IF NOT EXISTS clickstream;

CREATE EXTERNAL TABLE IF NOT EXISTS clickstream.bronze_clicks (
  event_id STRING,
  user_id STRING,
  session_id STRING,
  campaign_id STRING,
  page_url STRING,
  event_type STRING,
  event_ts TIMESTAMP,
  referrer STRING,
  user_agent STRING
)
PARTITIONED BY (dt STRING, hour STRING)
STORED AS PARQUET
LOCATION 's3a://clickstream-lake/bronze/clicks/';

CREATE EXTERNAL TABLE IF NOT EXISTS clickstream.silver_sessions (
  session_id STRING,
  user_id STRING,
  session_start TIMESTAMP,
  session_end TIMESTAMP,
  page_views INT,
  is_bounce BOOLEAN
)
STORED AS PARQUET
LOCATION 's3a://clickstream-lake/silver/sessions/';

CREATE EXTERNAL TABLE IF NOT EXISTS clickstream.dim_campaigns (
  campaign_id STRING,
  campaign_name STRING,
  channel STRING,
  start_date DATE,
  budget_usd DOUBLE
)
STORED AS PARQUET
LOCATION 's3a://clickstream-lake/dim/campaigns/';
