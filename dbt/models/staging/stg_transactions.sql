-- models/staging/stg_transactions.sql
-- ─────────────────────────────────────────────────────────────────────────────
-- Staging layer: clean, cast, and standardise raw.transactions
-- No business logic here — just reliable types and naming conventions.
-- ─────────────────────────────────────────────────────────────────────────────

{{ config(
    materialized = 'view',
    tags         = ['staging', 'crypto', 'daily']
) }}

with source as (

    select * from {{ source('raw', 'transactions') }}

),

cleaned as (

    select
        -- identifiers
        transaction_id,
        sender_user_id,
        receiver_user_id,
        sender_wallet,
        receiver_wallet,

        -- timestamps
        timestamp::timestamptz                          as transaction_at,
        date_trunc('hour', timestamp::timestamptz)      as transaction_hour,
        timestamp::timestamptz::date                    as transaction_date,
        ingested_at,

        -- rail & classification
        lower(trim(rail))                               as rail,
        lower(trim(status))                             as status,
        lower(trim(purpose))                            as purpose,

        -- amounts
        amount::numeric(24, 8)                          as amount,
        upper(trim(currency))                           as currency,
        amount_usd::numeric(18, 2)                      as amount_usd,

        -- jurisdiction
        upper(trim(sender_jurisdiction))                as sender_jurisdiction,
        upper(trim(receiver_jurisdiction))              as receiver_jurisdiction,
        lower(trim(sender_risk_tier))                   as sender_risk_tier,
        lower(trim(receiver_risk_tier))                 as receiver_risk_tier,

        -- AML flags
        coalesce(is_suspicious, false)                  as is_suspicious,
        anomaly_pattern,
        coalesce(pvara_reportable, false)               as pvara_reportable,

        -- derived corridor flag
        case
            when lower(sender_risk_tier) = 'high'
              or lower(receiver_risk_tier) = 'high'
            then true
            else false
        end                                             as is_high_risk_corridor

    from source

    where
        -- basic sanity filter
        transaction_id is not null
        and amount > 0
        and timestamp is not null

)

select * from cleaned
