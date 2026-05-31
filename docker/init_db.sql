-- docker/init_db.sql
-- Creates the crypto_rails database and schemas on first boot

CREATE DATABASE crypto_rails;
CREATE DATABASE mlflow;

\c crypto_rails;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS marts;

GRANT ALL PRIVILEGES ON DATABASE crypto_rails TO airflow;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA raw TO airflow;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA staging TO airflow;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA marts TO airflow;
