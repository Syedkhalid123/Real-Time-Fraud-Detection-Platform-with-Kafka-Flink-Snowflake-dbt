{{ config(materialized='table') }}

SELECT DISTINCT
    device_type,
    os
FROM {{ ref('stg_fraud_events') }}

UNION

SELECT DISTINCT
    device_type,
    os
FROM {{ ref('stg_valid_events') }}
