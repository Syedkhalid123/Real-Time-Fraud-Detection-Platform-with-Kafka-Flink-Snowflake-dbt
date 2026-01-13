{{ config(materialized='table') }}

SELECT *
FROM {{ ref('fact_events') }}
WHERE amount > 50000
   OR event_type IN ('payment_failed','refund_requested')