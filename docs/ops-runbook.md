# Ops runbook

## Services

```bash
docker compose ps
docker compose logs -f kafka
docker compose logs -f minio
```

## Common commands

| Task | Command |
|------|---------|
| Current path | `pwd` |
| List files | `ls -la` |
| Tail Kafka logs | `docker compose logs -f kafka` |
| Consumer smoke | `kafka-console-consumer ...` (see README) |
| Replay pipeline | `./scripts/run_pipeline.sh` |
| dbt only | `dbt build --project-dir dbt --profiles-dir .` |

## Troubleshooting

- **No Kafka messages:** run producer first; check `localhost:9092`.
- **MinIO upload fails:** `docker compose up minio minio-init`; console http://localhost:9001.
- **dbt source missing:** run pipeline steps 1–4 before `dbt build`.
