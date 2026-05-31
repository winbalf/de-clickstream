# Kubernetes (minikube) — stubs

Mirror `docker-compose.yml` services with Helm charts:

- `bitnami/kafka` or Strimzi
- `minio/minio` chart
- `bitnami/spark`
- Postgres for dbt

Deploy order: MinIO bucket init -> Kafka -> Postgres -> Spark jobs -> dbt Job.

See Apache Airflow Helm chart when adding schedulers to the cluster.
