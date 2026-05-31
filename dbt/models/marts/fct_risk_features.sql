-- models/marts/fct_risk_features.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Fact table: one row per transaction, enriched with ML-ready features.
-- This is the direct input to the XGBoost AML classifier.
-- ─────────────────────────────────────────────────────────────────────────────

{{ config(
    materialized = 'table',
    tags         = ['mart', 'ml', 'aml', 'daily']
) }}

with base as (

    select * from {{ ref('stg_transactions') }}

),

wallet_features as (

    select * from {{ ref('dim_wallets') }}

),

-- Rolling 24h velocity per sender wallet
sender_velocity_24h as (

    select
        t.transaction_id,
        count(h.transaction_id)         as sender_txn_count_24h,
        sum(h.amount_usd)               as sender_volume_24h_usd,
        count(distinct h.receiver_wallet) as sender_unique_receivers_24h

    from base t
    left join base h
        on  t.sender_wallet = h.sender_wallet
        and h.transaction_at between t.transaction_at - interval '24 hours'
                                 and t.transaction_at
        and h.transaction_id != t.transaction_id

    group by t.transaction_id

),

enriched as (

    select
        -- keys
        b.transaction_id,
        b.transaction_at,
        b.transaction_date,

        -- rail encoding (for tree models)
        b.rail,
        case b.rail
            when 'crypto'      then 0
            when 'p2p'         then 1
            when 'fiat'        then 2
            when 'stablecoin'  then 3
            else 4
        end                                         as rail_encoded,

        -- amount features
        b.amount_usd,
        log(greatest(b.amount_usd, 1))              as log_amount_usd,
        case
            when b.amount_usd between 9000 and 9999 then 1 else 0
        end                                         as is_structuring_amount,
        case
            when b.amount_usd % 1000 = 0 then 1 else 0
        end                                         as is_round_amount,
        case
            when b.amount_usd > 3600 then 1 else 0
        end                                         as exceeds_pvara_threshold,

        -- jurisdiction features
        b.sender_jurisdiction,
        b.receiver_jurisdiction,
        case b.sender_risk_tier
            when 'high'   then 3
            when 'medium' then 2
            else 1
        end                                         as sender_risk_score,
        case b.receiver_risk_tier
            when 'high'   then 3
            when 'medium' then 2
            else 1
        end                                         as receiver_risk_score,
        case
            when b.sender_risk_tier = 'high'
              or b.receiver_risk_tier = 'high' then 1 else 0
        end                                         as high_risk_corridor_flag,

        -- same jurisdiction (potential circular)
        case
            when b.sender_jurisdiction = b.receiver_jurisdiction then 1 else 0
        end                                         as same_jurisdiction_flag,

        -- velocity features (24h rolling)
        coalesce(v.sender_txn_count_24h, 0)         as sender_txn_count_24h,
        coalesce(v.sender_volume_24h_usd, 0)        as sender_volume_24h_usd,
        coalesce(v.sender_unique_receivers_24h, 0)  as sender_unique_receivers_24h,

        -- wallet-level features (from dim_wallets)
        coalesce(sw.total_txns, 0)                  as sender_total_txns,
        coalesce(sw.total_volume_usd, 0)            as sender_lifetime_volume_usd,
        coalesce(sw.unique_counterparties_sent, 0)  as sender_counterparty_count,
        coalesce(sw.distinct_jurisdictions, 0)      as sender_jurisdiction_count,
        coalesce(sw.suspicious_txns, 0)             as sender_prior_suspicious,
        coalesce(rw.total_txns, 0)                  as receiver_total_txns,
        coalesce(rw.suspicious_txns, 0)             as receiver_prior_suspicious,

        -- status
        b.status,
        case b.status
            when 'completed' then 0
            when 'pending'   then 1
            when 'flagged'   then 2
            when 'failed'    then 3
            else 4
        end                                         as status_encoded,

        -- label (for supervised training)
        b.is_suspicious                             as label_is_suspicious,
        b.anomaly_pattern,
        b.pvara_reportable

    from base b

    left join sender_velocity_24h v
        on b.transaction_id = v.transaction_id

    left join wallet_features sw
        on b.sender_wallet = sw.wallet_address

    left join wallet_features rw
        on b.receiver_wallet = rw.wallet_address

)

select * from enriched
