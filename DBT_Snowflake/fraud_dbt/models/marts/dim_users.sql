{{ config(materialized='table') }}

WITH users AS (
    SELECT
        user_id,
        country,
        city,
        device_type,
        os
    FROM {{ ref('stg_valid_events') }}

    UNION ALL

    SELECT
        user_id,
        country,
        city,
        device_type,
        os
    FROM {{ ref('stg_fraud_events') }}
)

SELECT
    user_id,
    ANY_VALUE(country) AS country,
    ANY_VALUE(city) AS city,
    ANY_VALUE(device_type) AS device_type,
    ANY_VALUE(os) AS os
FROM users
GROUP BY user_id
