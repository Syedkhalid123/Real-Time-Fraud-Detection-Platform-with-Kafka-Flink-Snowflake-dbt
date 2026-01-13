{{ config(materialized='table') }}

SELECT
    event_id,
    session_id,
    user_id,
    event_type,
    event_time,
    amount,
    currency,
    merchant_id,
    payment_method,
    device_type,
    os,
    ip_address,
    country,
    city,
    source,
    schema_version,
    ingested_at
FROM {{ ref('stg_valid_events') }}

UNION ALL

SELECT
    event_id,
    session_id,
    user_id,
    event_type,
    event_time,
    amount,
    currency,
    merchant_id,
    payment_method,
    device_type,
    os,
    ip_address,
    country,
    city,
    source,
    schema_version,
    ingested_at
FROM {{ ref('stg_fraud_events') }}
