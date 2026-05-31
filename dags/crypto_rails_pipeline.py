"""
crypto-rails-monitor | Airflow DAG
-----------------------------------
Orchestrates the full pipeline:
  1. run_simulator     → generate synthetic transactions
  2. validate_raw      → schema + quality checks on raw JSON
  3. load_to_postgres  → bulk-insert into raw.transactions
  4. trigger_dbt       → run dbt transformations
  5. trigger_ml        → retrain AML model if enough new data

Schedule: every 6 hours in production; @once for local dev.
"""

from __future__ import annotations

import glob
import json
import logging
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
RAW_DATA_DIR = Path(os.getenv("SIMULATOR_OUTPUT_DIR", "/tmp/crypto_rails_raw"))
PROCESSED_DIR = Path(os.getenv("PROCESSED_DIR", "/tmp/crypto_rails_processed"))
DB_CONN_STR = os.getenv(
    "POSTGRES_CONN",
    "postgresql://airflow:airflow@postgres:5432/crypto_rails"
)
DBT_PROJECT_DIR = os.getenv("DBT_PROJECT_DIR", "/opt/airflow/dbt")
ML_SCRIPT = os.getenv("ML_TRAIN_SCRIPT", "/opt/airflow/ml/train.py")

PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

DEFAULT_ARGS = {
    "owner": "ahmed_raza",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

# ── Task Functions ─────────────────────────────────────────────────────────────

def run_simulator(**context):
    """
    Kick off the transaction producer.
    In production this would be a Kafka consumer; here we generate a batch.
    """
    script = Path(__file__).parent.parent / "simulator" / "transaction_producer.py"
    result = subprocess.run(
        ["python", str(script)],
        capture_output=True,
        text=True,
        env={**os.environ, "BATCH_SIZE": "500", "SLEEP_SECONDS": "0"},
    )
    if result.returncode != 0:
        raise RuntimeError(f"Simulator failed:\n{result.stderr}")
    logger.info(result.stdout)


def validate_raw(**context):
    """
    Schema + data quality checks on raw JSON files.
    Fails the DAG if critical quality thresholds are breached.
    """
    REQUIRED_FIELDS = {
        "transaction_id", "timestamp", "rail", "sender_wallet",
        "receiver_wallet", "amount", "currency", "amount_usd",
        "sender_jurisdiction", "receiver_jurisdiction", "status",
    }
    VALID_RAILS = {"crypto", "p2p", "fiat", "stablecoin"}
    VALID_STATUSES = {"completed", "pending", "failed", "flagged"}

    files = list(RAW_DATA_DIR.glob("*.json"))
    if not files:
        raise FileNotFoundError(f"No raw JSON files found in {RAW_DATA_DIR}")

    total, invalid = 0, 0
    errors: list[str] = []

    for fpath in files:
        with open(fpath) as f:
            records = json.load(f)

        for rec in records:
            total += 1
            rec_errors = []

            # Field presence
            missing = REQUIRED_FIELDS - set(rec.keys())
            if missing:
                rec_errors.append(f"missing fields: {missing}")

            # Rail validity
            if rec.get("rail") not in VALID_RAILS:
                rec_errors.append(f"invalid rail: {rec.get('rail')}")

            # Status validity
            if rec.get("status") not in VALID_STATUSES:
                rec_errors.append(f"invalid status: {rec.get('status')}")

            # Amount sanity
            if not isinstance(rec.get("amount"), (int, float)) or rec.get("amount", 0) < 0:
                rec_errors.append(f"invalid amount: {rec.get('amount')}")

            if rec_errors:
                invalid += 1
                errors.append(f"{rec.get('transaction_id', '?')}: {'; '.join(rec_errors)}")

    error_rate = invalid / total if total else 0
    logger.info(f"Validation complete: {total} records, {invalid} invalid ({error_rate:.1%})")

    if error_rate > 0.05:   # fail if >5% records are invalid
        raise ValueError(
            f"Data quality gate failed: {error_rate:.1%} invalid records.\n"
            + "\n".join(errors[:20])
        )

    # Push metrics to XCom for downstream tasks
    context["ti"].xcom_push(key="record_count", value=total)
    context["ti"].xcom_push(key="invalid_count", value=invalid)


def load_to_postgres(**context):
    """
    Bulk-insert validated records into raw.transactions.
    Uses psycopg2 with executemany for efficiency.
    Moves processed files to PROCESSED_DIR to avoid re-ingestion.
    """
    import psycopg2
    from psycopg2.extras import execute_values

    files = list(RAW_DATA_DIR.glob("*.json"))
    all_records = []
    for fpath in files:
        with open(fpath) as f:
            all_records.extend(json.load(f))

    if not all_records:
        logger.warning("No records to load.")
        return

    conn = psycopg2.connect(DB_CONN_STR)
    cur = conn.cursor()

    # Ensure raw schema + table exist
    cur.execute("""
        CREATE SCHEMA IF NOT EXISTS raw;

        CREATE TABLE IF NOT EXISTS raw.transactions (
            transaction_id       TEXT PRIMARY KEY,
            timestamp            TIMESTAMPTZ,
            rail                 TEXT,
            sender_wallet        TEXT,
            receiver_wallet      TEXT,
            sender_user_id       TEXT,
            receiver_user_id     TEXT,
            amount               NUMERIC(24, 8),
            currency             TEXT,
            amount_usd           NUMERIC(18, 2),
            sender_jurisdiction  TEXT,
            receiver_jurisdiction TEXT,
            sender_risk_tier     TEXT,
            receiver_risk_tier   TEXT,
            purpose              TEXT,
            status               TEXT,
            is_suspicious        BOOLEAN,
            anomaly_pattern      TEXT,
            pvara_reportable     BOOLEAN,
            ingested_at          TIMESTAMPTZ DEFAULT NOW()
        );
    """)

    rows = [
        (
            r["transaction_id"], r["timestamp"], r["rail"],
            r["sender_wallet"], r["receiver_wallet"],
            r.get("sender_user_id"), r.get("receiver_user_id"),
            r["amount"], r["currency"], r["amount_usd"],
            r["sender_jurisdiction"], r["receiver_jurisdiction"],
            r.get("sender_risk_tier"), r.get("receiver_risk_tier"),
            r.get("purpose"), r["status"],
            r.get("is_suspicious", False), r.get("anomaly_pattern"),
            r.get("pvara_reportable", False),
        )
        for r in all_records
    ]

    execute_values(
        cur,
        """
        INSERT INTO raw.transactions (
            transaction_id, timestamp, rail,
            sender_wallet, receiver_wallet,
            sender_user_id, receiver_user_id,
            amount, currency, amount_usd,
            sender_jurisdiction, receiver_jurisdiction,
            sender_risk_tier, receiver_risk_tier,
            purpose, status,
            is_suspicious, anomaly_pattern, pvara_reportable
        ) VALUES %s
        ON CONFLICT (transaction_id) DO NOTHING
        """,
        rows,
    )

    conn.commit()
    cur.close()
    conn.close()

    # Archive processed files
    for fpath in files:
        fpath.rename(PROCESSED_DIR / fpath.name)

    logger.info(f"Loaded {len(rows)} records into raw.transactions")
    context["ti"].xcom_push(key="loaded_count", value=len(rows))


def check_ml_retrain_threshold(**context):
    """
    Only trigger ML retraining if we've loaded enough new data.
    Threshold: 1,000 new records (configurable).
    """
    loaded = context["ti"].xcom_pull(
        task_ids="load_to_postgres", key="loaded_count"
    ) or 0
    threshold = int(os.getenv("ML_RETRAIN_THRESHOLD", 1000))

    if loaded >= threshold:
        logger.info(f"{loaded} records loaded — triggering ML retrain.")
        return "train_aml_model"
    else:
        logger.info(f"Only {loaded} records — skipping ML retrain.")
        return "skip_retrain"


# ── DAG Definition ─────────────────────────────────────────────────────────────

with DAG(
    dag_id="crypto_rails_pipeline",
    description="End-to-end crypto/P2P/stablecoin transaction intelligence pipeline",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 */6 * * *",   # every 6 hours
    start_date=days_ago(1),
    catchup=False,
    tags=["crypto", "fintech", "pvara", "aml", "data-engineering"],
) as dag:

    t1_simulate = PythonOperator(
        task_id="run_simulator",
        python_callable=run_simulator,
        doc_md="""
        **Run Transaction Simulator**
        Generates a batch of synthetic crypto/P2P/fiat/stablecoin transactions
        and writes them as JSON to the raw data directory.
        In production: replaced by a Kafka consumer.
        """,
    )

    t2_validate = PythonOperator(
        task_id="validate_raw",
        python_callable=validate_raw,
        doc_md="""
        **Validate Raw Data**
        Checks schema completeness, field validity, and data quality.
        Fails the DAG if error rate exceeds 5%.
        """,
    )

    t3_load = PythonOperator(
        task_id="load_to_postgres",
        python_callable=load_to_postgres,
        doc_md="""
        **Load to Postgres**
        Bulk-inserts validated records into raw.transactions.
        Idempotent via ON CONFLICT DO NOTHING.
        """,
    )

    t4_dbt = BashOperator(
        task_id="run_dbt_transformations",
        bash_command=f"""
            cd {DBT_PROJECT_DIR} &&
            dbt run --profiles-dir . --target prod &&
            dbt test --profiles-dir . --target prod
        """,
        doc_md="""
        **dbt Transformations**
        Runs staging → mart models and executes all dbt tests.
        Produces: stg_transactions, dim_wallets, fct_risk_features.
        """,
    )

    t5_ml = BashOperator(
        task_id="train_aml_model",
        bash_command=f"python {ML_SCRIPT} --log-to-mlflow",
        doc_md="""
        **Train AML Risk Model**
        Reads from dbt mart, trains XGBoost classifier,
        logs metrics and artifacts to MLflow, registers model.
        """,
    )

    # Pipeline dependency chain
    t1_simulate >> t2_validate >> t3_load >> t4_dbt >> t5_ml
