#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PY="${ROOT}/.venv/bin/python3"
[[ -x "$PY" ]] || PY=python3

if [[ -f .env ]]; then
  set -a
  # shellcheck source=/dev/null
  source .env
  set +a
fi

export PGURI="${PGURI:-postgresql://${POSTGRES_USER}:${POSTGRES_PASSWORD}@${POSTGRES_HOST:-localhost}:${POSTGRES_PORT:-5434}/${POSTGRES_DB}}"

echo "==> 1. Load campaign dimension"
"$PY" scripts/load_dim_campaigns.py --csv samples/campaigns.csv --pg-uri "$PGURI"

echo "==> 2. Publish click events to Kafka"
"$PY" kafka/producer/generate_clicks.py \
  --bootstrap-servers "${KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}" \
  --topic "${KAFKA_TOPIC_CLICKS:-clicks.raw}" \
  --jsonl samples/clicks.jsonl \
  --rate 50

echo "==> 3. Bronze: Kafka -> MinIO + Postgres"
"$PY" scripts/bronze_consume_kafka.py --max-messages 500 --pg-uri "$PGURI"

echo "==> 4. Silver: sessionize"
"$PY" scripts/silver_sessions.py --pg-uri "$PGURI"

echo "==> 5. dbt build"
export DBT_PROFILES_DIR="$ROOT"
if command -v dbt >/dev/null 2>&1; then
  dbt deps --project-dir dbt 2>/dev/null || true
  dbt build --project-dir dbt --profiles-dir "$ROOT"
else
  uvx --from dbt-postgres dbt build --project-dir dbt --profiles-dir "$ROOT"
fi

echo "Pipeline complete."
