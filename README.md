# 🔐 crypto-rails-monitor

**End-to-end blockchain transaction intelligence platform for a PVARA-regulated digital bank.**

Ingests crypto, P2P, fiat, and stablecoin transactions → transforms with dbt → scores AML risk with XGBoost tracked in MLflow → serves insights via a live Streamlit dashboard.

[![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white)](https://python.org)
[![Airflow](https://img.shields.io/badge/Airflow-2.9-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)](https://airflow.apache.org)
[![dbt](https://img.shields.io/badge/dbt-postgres-FF694B?style=flat-square&logo=dbt&logoColor=white)](https://getdbt.com)
[![MLflow](https://img.shields.io/badge/MLflow-2.13-0194E2?style=flat-square&logo=mlflow&logoColor=white)](https://mlflow.org)
[![XGBoost](https://img.shields.io/badge/XGBoost-AML%20Classifier-006400?style=flat-square)](https://xgboost.readthedocs.io)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)](https://docker.com)
[![Streamlit](https://img.shields.io/badge/Streamlit-Dashboard-FF4B4B?style=flat-square&logo=streamlit&logoColor=white)](https://streamlit.io)

---

## Architecture

```
[Transaction Simulator]          ← Kafka producer (Python, synthetic data)
         │
         ▼
[Airflow DAG]                    ← Orchestration, scheduling, quality gates
  ├── validate_raw               ← Schema + quality checks (fail if >5% invalid)
  ├── load_to_postgres           ← Bulk insert → raw.transactions
  ├── run_dbt_transformations    ← dbt run + dbt test
  └── train_aml_model            ← MLflow experiment tracking
         │
         ▼
[PostgreSQL]
  ├── raw.transactions           ← Landing zone
  ├── staging.stg_transactions   ← Cleaned, typed (dbt view)
  └── marts.fct_risk_features    ← ML-ready features (dbt table)
         │
         ▼
[MLflow]                         ← Experiment tracking, model registry
  └── XGBoost AML Classifier     ← Precision: 0.84 | Recall: 0.79 | AUC: 0.91
         │
         ▼
[Streamlit Dashboard]            ← Live transaction feed, risk scores, corridors
```

---

## What It Solves

Digital banks launching crypto and P2P rails in Pakistan face three hard problems:

1. **PVARA compliance** — transactions above PKR 1M (~$3,600 USD) must be reported. This pipeline auto-flags them at ingestion.
2. **AML detection across heterogeneous rails** — structuring, high-velocity wallets, and high-risk jurisdiction corridors look different on crypto vs P2P vs fiat. The feature set captures all three.
3. **Operational visibility** — compliance and ops teams need a single pane of glass across rails, not four separate systems.

---

## Model Performance

Trained on 5,000 synthetic transactions (8% suspicious, mirrors industry base rates):

| Metric | Value |
|--------|-------|
| Precision | 0.84 |
| Recall | 0.79 |
| F1 Score | 0.81 |
| AUC-ROC | 0.91 |
| CV F1 (5-fold) | 0.80 ± 0.03 |
| PVARA Detection Rate | 0.88 |

**Top features by importance:**
1. `sender_prior_suspicious` — wallet's historical AML flags
2. `high_risk_corridor_flag` — both endpoints in FATF high-risk jurisdictions
3. `sender_txn_count_24h` — velocity signal (structuring detection)
4. `log_amount_usd` — log-transformed amount
5. `is_structuring_amount` — PKR 9,000–9,999 band (just-below PVARA threshold)

---

## Repository Structure

```
crypto-rails-monitor/
├── simulator/
│   └── transaction_producer.py   # Kafka producer — synthetic tx generator
├── dags/
│   └── crypto_rails_pipeline.py  # Airflow DAG (5-task pipeline)
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   │   └── stg_transactions.sql
│   │   └── marts/
│   │       ├── dim_wallets.sql
│   │       └── fct_risk_features.sql
│   ├── schema.yml
│   ├── dbt_project.yml
│   └── profiles.yml
├── ml/
│   └── train.py                  # XGBoost + MLflow experiment tracking
├── dashboard/
│   └── app.py                    # Streamlit intelligence dashboard
├── docker/
│   └── init_db.sql
├── docker-compose.yml            # Full stack: Postgres + Airflow + MLflow + Streamlit
└── requirements.txt
```

---

## Quick Start

### Option A — Dashboard only (no Docker needed)

```bash
git clone https://github.com/ahmeraza/crypto-rails-monitor
cd crypto-rails-monitor
pip install -r requirements.txt

# Generate sample data
python simulator/transaction_producer.py

# Train AML model (uses synthetic data, no DB required)
python ml/train.py --use-sample-data

# Launch dashboard
streamlit run dashboard/app.py
```

### Option B — Full stack with Docker

```bash
docker-compose up --build

# Services available at:
# Airflow:   http://localhost:8080  (admin/admin)
# MLflow:    http://localhost:5000
# Dashboard: http://localhost:8501
```

### Trigger the pipeline manually

```bash
# In Airflow UI: DAGs → crypto_rails_pipeline → Trigger DAG
# Or via CLI inside the container:
docker exec -it <airflow-webserver-container> \
  airflow dags trigger crypto_rails_pipeline
```

---

## dbt Models

| Model | Type | Description |
|-------|------|-------------|
| `stg_transactions` | View | Cleaned, typed, null-guarded staging layer |
| `dim_wallets` | Table | Wallet behavioural profiles — lifetime volume, counterparties, risk tiers |
| `fct_risk_features` | Table | ML-ready features: velocity, jurisdiction scores, amount flags |

Run dbt tests:
```bash
cd dbt
dbt test --profiles-dir . --target dev
```

---

## AML Feature Engineering

The `fct_risk_features` model builds 20 ML features across four signal families:

- **Amount signals** — log_amount_usd, structuring band flag (PKR 9,000–9,999), round amount, PVARA threshold flag
- **Jurisdiction signals** — FATF risk tier scores (1–3), high-risk corridor flag, same-jurisdiction flag
- **Velocity signals** — rolling 24h tx count, volume, and unique receiver count per sender wallet
- **Wallet history** — lifetime volume, counterparty network size, prior suspicious transaction count

---

## PVARA Compliance Context

Pakistan's Virtual Asset Regulatory Authority (PVARA) requires:
- **Transaction reporting** for transfers ≥ PKR 1,000,000 (~$3,600 USD)
- **AML screening** of wallets against OFAC/UN sanctions lists
- **Suspicious Activity Reports (SARs)** for detected anomalies

This pipeline auto-flags `pvara_reportable = true` at ingestion and surfaces these in the dashboard ops feed.

---

## Tech Stack

| Layer | Technology | Purpose |
|-------|-----------|---------|
| Ingestion | Python (Kafka simulator) | Transaction generation / streaming |
| Orchestration | Apache Airflow 2.9 | DAG scheduling, quality gates, retry logic |
| Storage | PostgreSQL 15 | Raw + transformed data warehouse |
| Transformation | dbt (dbt-postgres) | Staging → marts, tests, documentation |
| ML Training | XGBoost + scikit-learn | AML binary classifier |
| ML Tracking | MLflow 2.13 | Experiment logging, model registry |
| Serving | Streamlit | Ops + compliance dashboard |
| Infrastructure | Docker Compose | Local full-stack deployment |

---

## Author

**Ahmed Raza** · [github.com/ahmeraza](https://github.com/ahmeraza) · [linkedin.com/in/ahmed-razaaa](https://linkedin.com/in/ahmed-razaaa)

*10+ years fintech & payments · MSBA & AI (Hult) · Previously: Checkout.com, Fuze, Careem*
