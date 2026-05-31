-- models/marts/dim_wallets.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Wallet dimension: aggregates behavioural features per wallet address.
-- Used as feature input for AML risk model and Streamlit dashboard.
-- ─────────────────────────────────────────────────────────────────────────────

{{ config(
    materialized = 'table',
    tags         = ['mart', 'aml', 'daily']
) }}

with sent as (

    select
        sender_wallet                                           as wallet_address,
        count(*)                                                as total_sent_txns,
        count(distinct receiver_wallet)                         as unique_counterparties_sent,
        sum(amount_usd)                                         as total_sent_usd,
        avg(amount_usd)                                         as avg_sent_usd,
        max(amount_usd)                                         as max_sent_usd,
        count(distinct sender_jurisdiction)                     as distinct_jurisdictions_sent,
        sum(case when is_high_risk_corridor then 1 else 0 end)  as high_risk_corridor_sent,
        sum(case when pvara_reportable then 1 else 0 end)       as pvara_reportable_sent,
        sum(case when is_suspicious then 1 else 0 end)          as suspicious_sent,
        min(transaction_at)                                     as first_seen,
        max(transaction_at)                                     as last_seen

    from {{ ref('stg_transactions') }}
    group by sender_wallet

),

received as (

    select
        receiver_wallet                                         as wallet_address,
        count(*)                                                as total_received_txns,
        count(distinct sender_wallet)                           as unique_counterparties_received,
        sum(amount_usd)                                         as total_received_usd,
        avg(amount_usd)                                         as avg_received_usd,
        max(amount_usd)                                         as max_received_usd,
        sum(case when is_high_risk_corridor then 1 else 0 end)  as high_risk_corridor_received,
        sum(case when is_suspicious then 1 else 0 end)          as suspicious_received

    from {{ ref('stg_transactions') }}
    group by receiver_wallet

),

combined as (

    select
        coalesce(s.wallet_address, r.wallet_address)            as wallet_address,

        -- activity
        coalesce(s.total_sent_txns, 0)                          as total_sent_txns,
        coalesce(r.total_received_txns, 0)                      as total_received_txns,
        coalesce(s.total_sent_txns, 0)
            + coalesce(r.total_received_txns, 0)                as total_txns,

        -- volume
        coalesce(s.total_sent_usd, 0)                           as total_sent_usd,
        coalesce(r.total_received_usd, 0)                       as total_received_usd,
        coalesce(s.total_sent_usd, 0)
            + coalesce(r.total_received_usd, 0)                 as total_volume_usd,

        -- averages
        coalesce(s.avg_sent_usd, 0)                             as avg_sent_usd,
        coalesce(r.avg_received_usd, 0)                         as avg_received_usd,
        coalesce(s.max_sent_usd, 0)                             as max_sent_usd,
        coalesce(r.max_received_usd, 0)                         as max_received_usd,

        -- network
        coalesce(s.unique_counterparties_sent, 0)               as unique_counterparties_sent,
        coalesce(r.unique_counterparties_received, 0)           as unique_counterparties_received,
        coalesce(s.distinct_jurisdictions_sent, 0)              as distinct_jurisdictions,

        -- risk signals
        coalesce(s.high_risk_corridor_sent, 0)
            + coalesce(r.high_risk_corridor_received, 0)        as high_risk_corridor_txns,
        coalesce(s.pvara_reportable_sent, 0)                    as pvara_reportable_txns,
        coalesce(s.suspicious_sent, 0)
            + coalesce(r.suspicious_received, 0)                as suspicious_txns,

        -- timeline
        s.first_seen,
        greatest(s.last_seen, r.wallet_address)                 as last_active,

        -- risk score (rule-based, pre-ML)
        case
            when coalesce(s.suspicious_sent, 0) + coalesce(r.suspicious_received, 0) > 3 then 'critical'
            when coalesce(s.high_risk_corridor_sent, 0)
                + coalesce(r.high_risk_corridor_received, 0) > 5 then 'high'
            when coalesce(s.pvara_reportable_sent, 0) > 2 then 'medium'
            else 'low'
        end                                                     as rule_based_risk_level

    from sent s
    full outer join received r on s.wallet_address = r.wallet_address

)

select
    wallet_address,
    total_sent_txns,
    total_received_txns,
    total_txns,
    total_sent_usd,
    total_received_usd,
    total_volume_usd,
    avg_sent_usd,
    avg_received_usd,
    max_sent_usd,
    max_received_usd,
    unique_counterparties_sent,
    unique_counterparties_received,
    distinct_jurisdictions,
    high_risk_corridor_txns,
    pvara_reportable_txns,
    suspicious_txns,
    first_seen,
    rule_based_risk_level,
    current_timestamp                                           as dbt_updated_at

from combined
where wallet_address is not null
