"""
crypto-rails-monitor | Streamlit Dashboard
-------------------------------------------
Real-time transaction intelligence dashboard for a PVARA-regulated
digital bank operating crypto, P2P, fiat, and stablecoin rails.

Run:
    streamlit run dashboard/app.py
"""

import json
import os
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

# ── Page Config ────────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="Crypto Rails Monitor",
    page_icon="🔐",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ── Styling ────────────────────────────────────────────────────────────────────
st.markdown("""
<style>
    .metric-card {
        background: #0f1117;
        border: 1px solid #1e2130;
        border-radius: 8px;
        padding: 1rem;
        margin-bottom: 0.5rem;
    }
    .risk-critical { color: #ff4b4b; font-weight: bold; }
    .risk-high     { color: #ff8c00; font-weight: bold; }
    .risk-medium   { color: #ffd700; font-weight: bold; }
    .risk-low      { color: #00c853; font-weight: bold; }
    .pvara-badge {
        background: #1A56DB22;
        border: 1px solid #1A56DB;
        border-radius: 4px;
        padding: 2px 8px;
        font-size: 0.75rem;
        color: #1A56DB;
    }
</style>
""", unsafe_allow_html=True)

# ── Data Generation (mirrors simulator) ───────────────────────────────────────
RAILS = ["crypto", "p2p", "fiat", "stablecoin"]
RAIL_COLORS = {
    "crypto": "#F7931A", "p2p": "#1A56DB",
    "fiat": "#00C853", "stablecoin": "#9C27B0"
}
HIGH_RISK = ["AF", "IR", "KP", "MM", "SY"]
MEDIUM_RISK = ["PK", "AE", "NG", "KE", "TR"]
ALL_JURISDICTIONS = HIGH_RISK + MEDIUM_RISK + ["US", "GB", "DE", "SG", "JP", "CA"]
ANOMALY_PATTERNS = ["structuring", "high_velocity", "high_risk_corridor", "round_amount", None]
CURRENCIES = {"crypto": "BTC", "p2p": "PKR", "fiat": "USD", "stablecoin": "USDT"}


@st.cache_data(ttl=30)
def generate_transactions(n: int = 300) -> pd.DataFrame:
    np.random.seed(int(datetime.now().timestamp()) % 1000)
    records = []
    base_time = datetime.now(timezone.utc)

    for i in range(n):
        rail = random.choices(RAILS, weights=[0.30, 0.35, 0.20, 0.15])[0]
        is_sus = random.random() < 0.08
        sender_j = random.choice(ALL_JURISDICTIONS)
        receiver_j = random.choice(ALL_JURISDICTIONS)

        amount_usd = (
            random.uniform(9000, 9999) if is_sus and random.random() < 0.3
            else random.lognormvariate(7 if is_sus else 5, 1.5)
        )

        records.append({
            "transaction_id":     str(uuid.uuid4())[:8],
            "timestamp":          base_time - timedelta(minutes=random.randint(0, 360)),
            "rail":               rail,
            "amount_usd":         round(amount_usd, 2),
            "currency":           CURRENCIES[rail],
            "sender_jurisdiction": sender_j,
            "receiver_jurisdiction": receiver_j,
            "is_suspicious":      is_sus,
            "pvara_reportable":   amount_usd > 3600,
            "status":             random.choices(
                ["completed", "pending", "failed", "flagged"],
                weights=[0.78, 0.10, 0.06, 0.06] if is_sus else [0.84, 0.10, 0.05, 0.01]
            )[0],
            "anomaly_pattern":    random.choice(ANOMALY_PATTERNS) if is_sus else None,
            "risk_score":         round(random.uniform(0.6, 0.99) if is_sus else random.uniform(0.01, 0.35), 3),
            "risk_level":         random.choice(["critical", "high"]) if is_sus else random.choice(["low", "medium"]),
        })

    df = pd.DataFrame(records).sort_values("timestamp", ascending=False)
    return df


# ── Sidebar ────────────────────────────────────────────────────────────────────
with st.sidebar:
    st.image("https://img.shields.io/badge/PVARA-Compliant-1A56DB?style=flat-square", use_container_width=False)
    st.markdown("## 🔐 Crypto Rails Monitor")
    st.markdown("*AML Intelligence Dashboard*")
    st.divider()

    rail_filter = st.multiselect(
        "Payment Rail", RAILS, default=RAILS,
        help="Filter by transaction rail"
    )
    risk_filter = st.multiselect(
        "Risk Level", ["critical", "high", "medium", "low"],
        default=["critical", "high", "medium", "low"]
    )
    pvara_only = st.checkbox("PVARA Reportable Only", value=False)
    suspicious_only = st.checkbox("Suspicious Only", value=False)
    st.divider()
    st.markdown("**Data Window**")
    hours = st.slider("Last N hours", 1, 24, 6)
    st.divider()
    if st.button("🔄 Refresh Data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()
    st.caption(f"Last refresh: {datetime.now().strftime('%H:%M:%S')}")

# ── Load & Filter ──────────────────────────────────────────────────────────────
df = generate_transactions(400)
cutoff = datetime.now(timezone.utc) - timedelta(hours=hours)
df = df[df["timestamp"] >= cutoff]

if rail_filter:
    df = df[df["rail"].isin(rail_filter)]
if risk_filter:
    df = df[df["risk_level"].isin(risk_filter)]
if pvara_only:
    df = df[df["pvara_reportable"]]
if suspicious_only:
    df = df[df["is_suspicious"]]

# ── Header ─────────────────────────────────────────────────────────────────────
st.markdown("# 🔐 Crypto Rails Monitor")
st.markdown(f"**Digital Bank · PVARA Blockchain Analytics** &nbsp;|&nbsp; {datetime.now().strftime('%d %b %Y, %H:%M')} PKT")
st.divider()

# ── KPI Row ────────────────────────────────────────────────────────────────────
k1, k2, k3, k4, k5 = st.columns(5)

total_vol = df["amount_usd"].sum()
suspicious_count = df["is_suspicious"].sum()
pvara_count = df["pvara_reportable"].sum()
critical_count = (df["risk_level"] == "critical").sum()
flagged_count = (df["status"] == "flagged").sum()

k1.metric("Total Transactions", f"{len(df):,}", delta=f"+{len(df)//10} vs prev window")
k2.metric("Volume (USD)", f"${total_vol:,.0f}", delta=f"{total_vol/1e6:.1f}M total")
k3.metric("🚨 Suspicious", f"{suspicious_count}", delta=f"{suspicious_count/len(df)*100:.1f}% rate", delta_color="inverse")
k4.metric("📋 PVARA Reportable", f"{pvara_count}", delta=f"≥ PKR 1M threshold")
k5.metric("🔴 Critical Risk", f"{critical_count}", delta=f"{flagged_count} flagged", delta_color="inverse")

st.divider()

# ── Charts Row 1 ───────────────────────────────────────────────────────────────
col_left, col_right = st.columns([3, 2])

with col_left:
    st.subheader("Transaction Volume by Rail & Hour")
    df["hour"] = df["timestamp"].dt.floor("H")
    vol_by_hour_rail = df.groupby(["hour", "rail"])["amount_usd"].sum().reset_index()
    fig_vol = px.bar(
        vol_by_hour_rail, x="hour", y="amount_usd", color="rail",
        color_discrete_map=RAIL_COLORS,
        labels={"amount_usd": "Volume (USD)", "hour": "Hour", "rail": "Rail"},
        template="plotly_dark",
    )
    fig_vol.update_layout(
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(t=10, b=10), legend=dict(orientation="h", y=-0.2)
    )
    st.plotly_chart(fig_vol, use_container_width=True)

with col_right:
    st.subheader("Risk Level Distribution")
    risk_counts = df["risk_level"].value_counts().reset_index()
    risk_counts.columns = ["risk_level", "count"]
    risk_colors = {"critical": "#ff4b4b", "high": "#ff8c00", "medium": "#ffd700", "low": "#00c853"}
    fig_risk = px.pie(
        risk_counts, names="risk_level", values="count",
        color="risk_level", color_discrete_map=risk_colors,
        template="plotly_dark", hole=0.4,
    )
    fig_risk.update_layout(
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(t=10, b=10), showlegend=True,
        legend=dict(orientation="h", y=-0.1)
    )
    st.plotly_chart(fig_risk, use_container_width=True)

# ── Charts Row 2 ───────────────────────────────────────────────────────────────
col_a, col_b = st.columns(2)

with col_a:
    st.subheader("Jurisdiction Risk Corridors")
    corridor_df = df.groupby(["sender_jurisdiction", "receiver_jurisdiction"]).agg(
        txns=("transaction_id", "count"),
        suspicious=("is_suspicious", "sum"),
        volume=("amount_usd", "sum"),
    ).reset_index().nlargest(15, "txns")

    fig_chord = px.scatter(
        corridor_df,
        x="sender_jurisdiction", y="receiver_jurisdiction",
        size="txns", color="suspicious",
        color_continuous_scale=["#00c853", "#ffd700", "#ff4b4b"],
        template="plotly_dark",
        labels={"suspicious": "Suspicious Txns"},
        size_max=40,
    )
    fig_chord.update_layout(
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(t=10, b=10)
    )
    st.plotly_chart(fig_chord, use_container_width=True)

with col_b:
    st.subheader("AML Model Risk Score Distribution")
    fig_hist = px.histogram(
        df, x="risk_score", color="is_suspicious",
        nbins=40, template="plotly_dark",
        color_discrete_map={True: "#ff4b4b", False: "#1A56DB"},
        labels={"risk_score": "ML Risk Score", "is_suspicious": "Suspicious"},
        barmode="overlay", opacity=0.7,
    )
    fig_hist.add_vline(x=0.5, line_dash="dash", line_color="white", annotation_text="Threshold")
    fig_hist.update_layout(
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(t=10, b=10)
    )
    st.plotly_chart(fig_hist, use_container_width=True)

# ── Anomaly Breakdown ──────────────────────────────────────────────────────────
st.subheader("🔍 Detected Anomaly Patterns")
suspicious_df = df[df["is_suspicious"]].copy()
if not suspicious_df.empty:
    pattern_counts = suspicious_df["anomaly_pattern"].value_counts().reset_index()
    pattern_counts.columns = ["pattern", "count"]
    fig_pat = px.bar(
        pattern_counts, x="count", y="pattern", orientation="h",
        color="count", color_continuous_scale="Reds",
        template="plotly_dark",
        labels={"count": "Detections", "pattern": "AML Pattern"},
    )
    fig_pat.update_layout(
        plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
        margin=dict(t=10, b=10), showlegend=False,
        yaxis=dict(categoryorder="total ascending"),
    )
    st.plotly_chart(fig_pat, use_container_width=True)
else:
    st.info("No suspicious transactions in current filter window.")

# ── Transaction Feed ───────────────────────────────────────────────────────────
st.subheader("📡 Live Transaction Feed")

display_df = df.copy()
display_df["timestamp"] = display_df["timestamp"].dt.strftime("%H:%M:%S")
display_df["amount_usd"] = display_df["amount_usd"].apply(lambda x: f"${x:,.2f}")
display_df["risk_score"] = display_df["risk_score"].apply(lambda x: f"{x:.3f}")

def style_risk(val):
    colors = {"critical": "#ff4b4b", "high": "#ff8c00", "medium": "#ffd700", "low": "#00c853"}
    return f"color: {colors.get(val, 'white')}; font-weight: bold"

def style_suspicious(val):
    return "color: #ff4b4b; font-weight: bold" if val else ""

styled = (
    display_df[[
        "timestamp", "transaction_id", "rail", "amount_usd",
        "sender_jurisdiction", "receiver_jurisdiction",
        "risk_level", "risk_score", "status", "is_suspicious", "pvara_reportable"
    ]]
    .head(50)
    .style
    .applymap(style_risk, subset=["risk_level"])
    .applymap(style_suspicious, subset=["is_suspicious"])
)

st.dataframe(styled, use_container_width=True, height=400)

# ── Footer ─────────────────────────────────────────────────────────────────────
st.divider()
st.caption(
    "crypto-rails-monitor · Ahmed Raza · github.com/ahmeraza · "
    "Pipeline: Airflow → Postgres → dbt → XGBoost (MLflow) → Streamlit"
)
