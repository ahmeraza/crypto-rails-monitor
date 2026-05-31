"""
crypto-rails-monitor | Transaction Simulator
--------------------------------------------
Simulates a Kafka producer emitting realistic crypto, P2P, fiat,
and stablecoin transactions for a PVARA-regulated digital bank.

In production this would connect to a real Kafka broker.
Here we write to a local JSON sink so the Airflow DAG can ingest
without requiring a running Kafka cluster.
"""

import json
import random
import time
import uuid
import os
from datetime import datetime, timezone
from pathlib import Path

# ── Config ────────────────────────────────────────────────────────────────────
OUTPUT_DIR = Path(os.getenv("SIMULATOR_OUTPUT_DIR", "/tmp/crypto_rails_raw"))
BATCH_SIZE = int(os.getenv("BATCH_SIZE", 200))
SLEEP_SECONDS = float(os.getenv("SLEEP_SECONDS", 0))   # 0 = generate once and exit

OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

# ── Reference Data ─────────────────────────────────────────────────────────────
RAILS = ["crypto", "p2p", "fiat", "stablecoin"]
RAIL_WEIGHTS = [0.30, 0.35, 0.20, 0.15]

CRYPTOCURRENCIES = ["BTC", "ETH", "USDT", "USDC", "BNB", "SOL"]
STABLECOINS = ["USDT", "USDC", "DAI", "BUSD"]
FIAT_CURRENCIES = ["PKR", "USD", "AED", "SAR", "GBP"]

# Jurisdiction risk tiers (FATF-aligned)
HIGH_RISK_JURISDICTIONS = ["AF", "IR", "KP", "MM", "SY"]
MEDIUM_RISK_JURISDICTIONS = ["PK", "AE", "NG", "KE", "TR"]
LOW_RISK_JURISDICTIONS = ["US", "GB", "DE", "SG", "JP", "CA", "AU"]

JURISDICTIONS = (
    HIGH_RISK_JURISDICTIONS * 1
    + MEDIUM_RISK_JURISDICTIONS * 4
    + LOW_RISK_JURISDICTIONS * 10
)

WALLET_POOL = [f"0x{uuid.uuid4().hex[:40]}" for _ in range(500)]
USER_POOL = [f"user_{str(i).zfill(5)}" for i in range(1000)]

TRANSACTION_PURPOSES = [
    "remittance", "merchant_payment", "peer_transfer",
    "exchange", "investment", "unknown"
]

# ── Helpers ───────────────────────────────────────────────────────────────────

def jurisdiction_risk_tier(code: str) -> str:
    if code in HIGH_RISK_JURISDICTIONS:
        return "high"
    if code in MEDIUM_RISK_JURISDICTIONS:
        return "medium"
    return "low"


def generate_wallet_address(rail: str) -> str:
    if rail == "p2p":
        return f"PK{random.randint(10,99)}{uuid.uuid4().hex[:20].upper()}"
    return random.choice(WALLET_POOL)


def generate_amount(rail: str) -> dict:
    """Return amount + currency appropriate for each rail."""
    if rail == "crypto":
        currency = random.choice(CRYPTOCURRENCIES)
        amount = round(random.lognormvariate(0, 2), 6)   # fat-tailed like real crypto
    elif rail == "stablecoin":
        currency = random.choice(STABLECOINS)
        amount = round(random.uniform(10, 50_000), 2)
    elif rail == "p2p":
        currency = "PKR"
        amount = round(random.uniform(500, 500_000), 2)
    else:  # fiat
        currency = random.choice(FIAT_CURRENCIES)
        amount = round(random.uniform(100, 100_000), 2)
    return {"amount": amount, "currency": currency}


def inject_anomaly(tx: dict) -> dict:
    """
    Randomly inject AML-suspicious patterns for model training signal.
    ~8% of transactions get an anomaly flag.
    """
    if random.random() > 0.08:
        return tx

    pattern = random.choice([
        "structuring",        # just-below threshold amounts
        "high_velocity",      # many rapid txns same wallet
        "high_risk_corridor", # both ends in high-risk jurisdictions
        "round_amount",       # suspiciously round numbers
        "mixer_pattern",      # many small inflows → one large outflow
    ])

    if pattern == "structuring":
        tx["amount_usd"] = round(random.uniform(9_000, 9_999), 2)
    elif pattern == "round_amount":
        tx["amount_usd"] = float(random.choice([10000, 25000, 50000, 100000]))
    elif pattern == "high_risk_corridor":
        tx["sender_jurisdiction"] = random.choice(HIGH_RISK_JURISDICTIONS)
        tx["receiver_jurisdiction"] = random.choice(HIGH_RISK_JURISDICTIONS)

    tx["anomaly_pattern"] = pattern
    tx["is_suspicious"] = True
    return tx


def usd_equivalent(amount: float, currency: str) -> float:
    """Rough FX rates for feature engineering — not production rates."""
    rates = {
        "PKR": 0.0036, "AED": 0.27, "SAR": 0.27, "GBP": 1.27,
        "USD": 1.0, "BTC": 67_000, "ETH": 3_500, "BNB": 580,
        "SOL": 170, "USDT": 1.0, "USDC": 1.0, "DAI": 1.0,
        "BUSD": 1.0,
    }
    return round(amount * rates.get(currency, 1.0), 2)

# ── Core Generator ─────────────────────────────────────────────────────────────

def generate_transaction() -> dict:
    rail = random.choices(RAILS, weights=RAIL_WEIGHTS)[0]
    amt = generate_amount(rail)
    sender_j = random.choice(JURISDICTIONS)
    receiver_j = random.choice(JURISDICTIONS)

    tx = {
        "transaction_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "rail": rail,
        "sender_wallet": generate_wallet_address(rail),
        "receiver_wallet": generate_wallet_address(rail),
        "sender_user_id": random.choice(USER_POOL),
        "receiver_user_id": random.choice(USER_POOL),
        "amount": amt["amount"],
        "currency": amt["currency"],
        "amount_usd": usd_equivalent(amt["amount"], amt["currency"]),
        "sender_jurisdiction": sender_j,
        "receiver_jurisdiction": receiver_j,
        "sender_risk_tier": jurisdiction_risk_tier(sender_j),
        "receiver_risk_tier": jurisdiction_risk_tier(receiver_j),
        "purpose": random.choice(TRANSACTION_PURPOSES),
        "status": random.choices(
            ["completed", "pending", "failed", "flagged"],
            weights=[0.80, 0.10, 0.06, 0.04]
        )[0],
        "is_suspicious": False,
        "anomaly_pattern": None,
        "pvara_reportable": False,   # set below
    }

    # PVARA reporting threshold: transactions > PKR 1M equivalent (~$3,600 USD)
    tx["pvara_reportable"] = tx["amount_usd"] > 3_600

    tx = inject_anomaly(tx)
    return tx

# ── Batch Writer ───────────────────────────────────────────────────────────────

def write_batch(batch: list[dict]) -> Path:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    out_path = OUTPUT_DIR / f"txns_{ts}_{uuid.uuid4().hex[:8]}.json"
    with open(out_path, "w") as f:
        json.dump(batch, f, indent=2)
    return out_path


def run():
    print(f"[simulator] Starting — batch_size={BATCH_SIZE}, output={OUTPUT_DIR}")
    iteration = 0
    while True:
        batch = [generate_transaction() for _ in range(BATCH_SIZE)]
        path = write_batch(batch)
        suspicious = sum(1 for t in batch if t["is_suspicious"])
        pvara = sum(1 for t in batch if t["pvara_reportable"])
        print(
            f"[simulator] batch={iteration+1} | "
            f"txns={len(batch)} | suspicious={suspicious} | "
            f"pvara_reportable={pvara} | file={path.name}"
        )
        iteration += 1
        if SLEEP_SECONDS == 0:
            break
        time.sleep(SLEEP_SECONDS)
    print("[simulator] Done.")


if __name__ == "__main__":
    run()
