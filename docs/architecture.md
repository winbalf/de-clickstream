# Architecture

```mermaid
flowchart LR
  Producer[generate_clicks.py] --> Kafka[clicks.raw]
  Kafka --> Bronze[bronze_consume_kafka.py]
  Bronze --> MinIO[(MinIO lake)]
  Bronze --> PGraw[(Postgres raw)]
  PGraw --> Silver[silver_sessions.py]
  Silver --> PGraw
  PGraw --> dbt[dbt marts]
  dbt --> PGanalytics[(Postgres analytics)]
```

**Session rule:** 30-minute inactivity gap per `user_id` starts a new session.

**Medallion paths:**

- `bronze/clicks/dt=YYYY-MM-DD/hour=HH/*.parquet`
- `silver/sessions/sessions.parquet`
- `dim/campaigns/campaigns.parquet`
