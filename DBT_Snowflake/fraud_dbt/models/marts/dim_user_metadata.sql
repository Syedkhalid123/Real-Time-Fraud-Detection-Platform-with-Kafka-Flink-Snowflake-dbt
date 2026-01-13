{{ config(materialized='table') }}

SELECT DISTINCT
    user_id,
    country,
    city,
    source,
    schema_version
FROM {{ ref('stg_fraud_events') }}

UNION

SELECT DISTINCT
    user_id,
    country,
    city,
    source,
    schema_version
FROM {{ ref('stg_valid_events') }}
