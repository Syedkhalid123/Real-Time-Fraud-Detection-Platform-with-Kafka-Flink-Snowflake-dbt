{{ config(materialized='table') }}

SELECT
    DATE(event_time) AS fraud_date,
    COUNT(*)        AS fraud_events,
    COUNT(DISTINCT user_id) AS affected_users,
    SUM(amount)     AS total_fraud_amount,
    MAX(amount)     AS largest_fraud,
    MIN(event_time) AS first_fraud_time,
    MAX(event_time) AS last_fraud_time
FROM {{ ref('fact_fraud_events') }}
GROUP BY fraud_date
ORDER BY fraud_date DESC
