# de-clickstream

Local-first **clickstream analytics** pipeline: synthetic web clicks → **Kafka** → bronze lake (**MinIO**) → sessionized silver → **Postgres** → **dbt** marts.

## Stack

| Layer | Tool |
|-------|------|
| Streaming | Kafka (`clicks.raw`) |
| Processing | Spark jobs (optional) + Python bronze/silver scripts |
| Lake | MinIO (`s3://clickstream-lake/`) |
| Catalog | Hive DDL stubs (`hive/ddl/`) |
| Warehouse | Postgres `raw` + dbt `analytics` |
| Orchestration | `scripts/run_pipeline.sh`, Airflow DAG stub |
| CI/CD | `jenkins/Jenkinsfile` |

## Quickstart

```bash
cd de-clickstream
cp .env.example .env
cp profiles.yml.example profiles.yml
docker compose up -d
```

Wait for Kafka health (~40s), then:

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r scripts/requirements.txt -r kafka/producer/requirements.txt

export PGURI="postgresql://clickstream:clickstream@localhost:5434/clickstream"
./scripts/run_pipeline.sh
```

### Verify

```bash
psql "$PGURI" -c "SELECT count(*) FROM analytics.fct_sessions;"
psql "$PGURI" -c "SELECT * FROM analytics.fct_ctr_by_campaign LIMIT 5;"
```

### Kafka ops

```bash
docker exec -it de-clickstream-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 --topic clicks.raw --from-beginning --max-messages 5
```

### Spark (optional)

```bash
docker exec -it de-clickstream-spark spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.apache.hadoop:hadoop-aws:3.3.4 \
  /opt/spark-jobs/bronze_clicks_stream.py
```

## Project layout

| Path | Role |
|------|------|
| `kafka/producer/` | Synthetic event publisher |
| `scripts/` | Bronze consume, silver sessionize, dim load |
| `spark/jobs/` | Structured Streaming + batch Spark |
| `dbt/` | `stg_clicks`, `fct_sessions`, `fct_ctr_by_campaign` |
| `samples/` | Seed JSONL + campaigns CSV |
| `hive/ddl/` | External table definitions |
| `airflow/dags/` | Hourly pipeline DAG (enable Airflow in compose when needed) |

## Marts

- **fct_sessions** — session starts/ends, page views, bounce flag
- **fct_ctr_by_campaign** — daily clicks and unique users by campaign

## Docs

- [docs/architecture.md](docs/architecture.md)
- [docs/ops-runbook.md](docs/ops-runbook.md)
