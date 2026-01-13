{{ config(materialized='table') }}

SELECT
    user_id,
    COUNT(*)                           AS fraud_events,
    SUM(amount)                        AS fraud_amount,
    MAX(event_time)                    AS last_fraud_time,

    /* RISK SCORE */
    CASE
        WHEN COUNT(*) >= 10 AND SUM(amount) > 200000 THEN 95
        WHEN COUNT(*) >= 5  AND SUM(amount) > 100000 THEN 80
        WHEN COUNT(*) >= 3  THEN 60
        WHEN COUNT(*) >= 1  THEN 30
        ELSE 0
    END AS risk_score

FROM {{ ref('fact_fraud_events') }}
GROUP BY user_id