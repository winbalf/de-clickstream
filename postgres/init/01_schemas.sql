CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS analytics;
COMMENT ON SCHEMA raw IS 'Landing zone synced from MinIO lake';
COMMENT ON SCHEMA analytics IS 'dbt marts';
