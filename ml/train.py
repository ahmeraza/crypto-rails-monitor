"""
crypto-rails-monitor | AML Risk Model Training
-----------------------------------------------
Reads from dbt mart (fct_risk_features), trains an XGBoost classifier
to detect suspicious transactions, and logs everything to MLflow.

MLflow tracking:
  - Parameters: model hyperparameters
  - Metrics: precision, recall, F1, AUC-ROC, PVARA detection rate
  - Artifacts: model, feature importance plot, confusion matrix
  - Model registry: registered as "aml_risk_classifier"

Run:
    python ml/train.py
    python ml/train.py --log-to-mlflow
    python ml/train.py --use-sample-data   # no DB required
"""

import argparse
import json
import logging
import os
import warnings
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import (
    classification_report,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import StratifiedKFold, cross_val_score, train_test_split
from sklearn.preprocessing import LabelEncoder

warnings.filterwarnings("ignore")
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────
DB_CONN_STR = os.getenv(
    "POSTGRES_CONN",
    "postgresql://airflow:airflow@localhost:5432/crypto_rails"
)
MLFLOW_TRACKING_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
MODEL_NAME = "aml_risk_classifier"
ARTIFACT_DIR = Path("/tmp/mlflow_artifacts")
ARTIFACT_DIR.mkdir(parents=True, exist_ok=True)

FEATURE_COLS = [
    "rail_encoded",
    "log_amount_usd",
    "is_structuring_amount",
    "is_round_amount",
    "exceeds_pvara_threshold",
    "sender_risk_score",
    "receiver_risk_score",
    "high_risk_corridor_flag",
    "same_jurisdiction_flag",
    "sender_txn_count_24h",
    "sender_volume_24h_usd",
    "sender_unique_receivers_24h",
    "sender_total_txns",
    "sender_lifetime_volume_usd",
    "sender_counterparty_count",
    "sender_jurisdiction_count",
    "sender_prior_suspicious",
    "receiver_total_txns",
    "receiver_prior_suspicious",
    "status_encoded",
]
LABEL_COL = "label_is_suspicious"

# ── Data Loading ───────────────────────────────────────────────────────────────

def load_from_db() -> pd.DataFrame:
    import psycopg2
    conn = psycopg2.connect(DB_CONN_STR)
    query = f"""
        SELECT {', '.join(FEATURE_COLS)}, {LABEL_COL}, pvara_reportable, anomaly_pattern
        FROM marts.fct_risk_features
        WHERE transaction_at >= NOW() - INTERVAL '30 days'
    """
    df = pd.read_sql(query, conn)
    conn.close()
    logger.info(f"Loaded {len(df)} records from DB")
    return df


def generate_sample_data(n: int = 5000) -> pd.DataFrame:
    """
    Generate synthetic feature data for local dev without a DB.
    Mirrors the distributions produced by fct_risk_features.
    """
    np.random.seed(42)
    n_suspicious = int(n * 0.08)
    n_normal = n - n_suspicious

    def make_records(count, suspicious):
        return {
            "rail_encoded": np.random.randint(0, 4, count),
            "log_amount_usd": np.random.normal(6 if suspicious else 4, 1.5, count),
            "is_structuring_amount": np.random.binomial(1, 0.4 if suspicious else 0.02, count),
            "is_round_amount": np.random.binomial(1, 0.3 if suspicious else 0.05, count),
            "exceeds_pvara_threshold": np.random.binomial(1, 0.5 if suspicious else 0.1, count),
            "sender_risk_score": np.random.choice([1, 2, 3], count, p=[0.2, 0.3, 0.5] if suspicious else [0.7, 0.2, 0.1]),
            "receiver_risk_score": np.random.choice([1, 2, 3], count, p=[0.2, 0.3, 0.5] if suspicious else [0.7, 0.2, 0.1]),
            "high_risk_corridor_flag": np.random.binomial(1, 0.6 if suspicious else 0.05, count),
            "same_jurisdiction_flag": np.random.binomial(1, 0.1, count),
            "sender_txn_count_24h": np.random.poisson(15 if suspicious else 3, count),
            "sender_volume_24h_usd": np.random.exponential(20000 if suspicious else 3000, count),
            "sender_unique_receivers_24h": np.random.poisson(8 if suspicious else 2, count),
            "sender_total_txns": np.random.poisson(50 if suspicious else 20, count),
            "sender_lifetime_volume_usd": np.random.exponential(100000 if suspicious else 30000, count),
            "sender_counterparty_count": np.random.poisson(20 if suspicious else 8, count),
            "sender_jurisdiction_count": np.random.randint(1, 6 if suspicious else 3, count),
            "sender_prior_suspicious": np.random.poisson(2 if suspicious else 0, count),
            "receiver_total_txns": np.random.poisson(30, count),
            "receiver_prior_suspicious": np.random.poisson(1 if suspicious else 0, count),
            "status_encoded": np.random.choice([0, 1, 2, 3], count, p=[0.7, 0.1, 0.15, 0.05] if suspicious else [0.85, 0.1, 0.03, 0.02]),
            LABEL_COL: [suspicious] * count,
            "pvara_reportable": np.random.binomial(1, 0.5 if suspicious else 0.08, count),
            "anomaly_pattern": np.random.choice(
                ["structuring", "high_velocity", "high_risk_corridor", "round_amount", None],
                count,
                p=[0.2, 0.2, 0.2, 0.2, 0.2] if suspicious else [0, 0, 0, 0, 1]
            ),
        }

    df_sus = pd.DataFrame(make_records(n_suspicious, True))
    df_norm = pd.DataFrame(make_records(n_normal, False))
    df = pd.concat([df_sus, df_norm], ignore_index=True).sample(frac=1, random_state=42)
    logger.info(f"Generated {len(df)} synthetic records ({n_suspicious} suspicious, {n_normal} normal)")
    return df

# ── Training ───────────────────────────────────────────────────────────────────

def train(df: pd.DataFrame, log_to_mlflow: bool = False):
    from xgboost import XGBClassifier

    X = df[FEATURE_COLS].fillna(0)
    y = df[LABEL_COL].astype(int)

    logger.info(f"Class balance: {y.value_counts().to_dict()}")

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, stratify=y, random_state=42
    )

    # Scale positives to handle class imbalance
    scale_pos_weight = (y_train == 0).sum() / max((y_train == 1).sum(), 1)

    params = {
        "n_estimators": 300,
        "max_depth": 6,
        "learning_rate": 0.05,
        "subsample": 0.8,
        "colsample_bytree": 0.8,
        "scale_pos_weight": scale_pos_weight,
        "use_label_encoder": False,
        "eval_metric": "logloss",
        "random_state": 42,
        "n_jobs": -1,
    }

    model = XGBClassifier(**params)
    model.fit(
        X_train, y_train,
        eval_set=[(X_test, y_test)],
        verbose=False,
    )

    y_pred = model.predict(X_test)
    y_prob = model.predict_proba(X_test)[:, 1]

    metrics = {
        "precision":         round(precision_score(y_test, y_pred, zero_division=0), 4),
        "recall":            round(recall_score(y_test, y_pred, zero_division=0), 4),
        "f1":                round(f1_score(y_test, y_pred, zero_division=0), 4),
        "roc_auc":           round(roc_auc_score(y_test, y_prob), 4),
        "train_size":        len(X_train),
        "test_size":         len(X_test),
        "suspicious_in_test": int(y_test.sum()),
    }

    # PVARA detection rate: of PVARA-reportable suspicious txns, how many did we catch?
    pvara_mask = df.loc[X_test.index, "pvara_reportable"].astype(bool)
    if pvara_mask.sum() > 0:
        pvara_suspicious = y_test[pvara_mask]
        pvara_predicted = pd.Series(y_pred, index=y_test.index)[pvara_mask]
        metrics["pvara_detection_rate"] = round(
            recall_score(pvara_suspicious, pvara_predicted, zero_division=0), 4
        )

    logger.info("── Model Metrics ──────────────────────────────")
    for k, v in metrics.items():
        logger.info(f"  {k:30s} {v}")

    # Cross-validation
    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=42)
    cv_f1 = cross_val_score(model, X, y, cv=cv, scoring="f1", n_jobs=-1)
    metrics["cv_f1_mean"] = round(cv_f1.mean(), 4)
    metrics["cv_f1_std"] = round(cv_f1.std(), 4)
    logger.info(f"  {'cv_f1_mean':30s} {metrics['cv_f1_mean']} ± {metrics['cv_f1_std']}")

    # Feature importance
    importance_df = pd.DataFrame({
        "feature": FEATURE_COLS,
        "importance": model.feature_importances_,
    }).sort_values("importance", ascending=False)
    logger.info("\n── Top 10 Features ────────────────────────────")
    logger.info(importance_df.head(10).to_string(index=False))

    if log_to_mlflow:
        _log_mlflow(model, params, metrics, importance_df, X_test, y_test, y_pred)

    return model, metrics, importance_df


def _log_mlflow(model, params, metrics, importance_df, X_test, y_test, y_pred):
    import mlflow
    import mlflow.xgboost
    import matplotlib.pyplot as plt
    import seaborn as sns

    mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)
    mlflow.set_experiment("crypto-rails-aml")

    with mlflow.start_run(run_name="xgboost_aml_v1") as run:
        mlflow.log_params(params)
        mlflow.log_metrics(metrics)

        # Feature importance plot
        fig, ax = plt.subplots(figsize=(10, 6))
        top_features = importance_df.head(15)
        ax.barh(top_features["feature"][::-1], top_features["importance"][::-1], color="#1A56DB")
        ax.set_title("AML Model — Feature Importance (Top 15)", fontsize=14)
        ax.set_xlabel("XGBoost Importance Score")
        plt.tight_layout()
        fig_path = ARTIFACT_DIR / "feature_importance.png"
        fig.savefig(fig_path, dpi=150)
        plt.close()
        mlflow.log_artifact(str(fig_path))

        # Confusion matrix
        cm = confusion_matrix(y_test, y_pred)
        fig2, ax2 = plt.subplots(figsize=(5, 4))
        sns.heatmap(
            cm, annot=True, fmt="d", cmap="Blues", ax=ax2,
            xticklabels=["Normal", "Suspicious"],
            yticklabels=["Normal", "Suspicious"],
        )
        ax2.set_title("Confusion Matrix")
        ax2.set_ylabel("Actual")
        ax2.set_xlabel("Predicted")
        plt.tight_layout()
        cm_path = ARTIFACT_DIR / "confusion_matrix.png"
        fig2.savefig(cm_path, dpi=150)
        plt.close()
        mlflow.log_artifact(str(cm_path))

        # Log feature importance as JSON
        imp_path = ARTIFACT_DIR / "feature_importance.json"
        imp_path.write_text(importance_df.to_json(orient="records"))
        mlflow.log_artifact(str(imp_path))

        # Register model
        mlflow.xgboost.log_model(
            model,
            artifact_path="model",
            registered_model_name=MODEL_NAME,
        )

        logger.info(f"MLflow run logged: {run.info.run_id}")
        logger.info(f"Model registered as: {MODEL_NAME}")


# ── CLI ────────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Train AML risk classifier")
    parser.add_argument("--log-to-mlflow", action="store_true", help="Log run to MLflow")
    parser.add_argument("--use-sample-data", action="store_true", help="Use synthetic data (no DB)")
    parser.add_argument("--n-samples", type=int, default=5000, help="Synthetic sample size")
    args = parser.parse_args()

    if args.use_sample_data or os.getenv("USE_SAMPLE_DATA"):
        df = generate_sample_data(n=args.n_samples)
    else:
        try:
            df = load_from_db()
        except Exception as e:
            logger.warning(f"DB connection failed ({e}), falling back to sample data")
            df = generate_sample_data(n=args.n_samples)

    model, metrics, importance = train(df, log_to_mlflow=args.log_to_mlflow)
    logger.info("Training complete.")
