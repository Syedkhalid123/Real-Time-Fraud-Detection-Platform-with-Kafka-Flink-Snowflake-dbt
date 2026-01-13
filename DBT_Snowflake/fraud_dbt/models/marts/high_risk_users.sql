{{ config(materialized='table') }}

WITH base AS (
    SELECT
        user_id,
        event_type,
        event_time,
        amount,
        device_type,
        ip_address
    FROM {{ ref('stg_valid_events') }}

    UNION ALL

    SELECT
        user_id,
        event_type,
        event_time,
        amount,
        device_type,
        ip_address
    FROM {{ ref('stg_fraud_events') }}
),

-- 1️⃣ Failed login bursts
failed_logins AS (
    SELECT
        user_id,
        COUNT(*) AS failed_login_count
    FROM base
    WHERE event_type = 'payment_failed'
      AND event_time > DATEADD(minute, -10, CURRENT_TIMESTAMP)
    GROUP BY user_id
),

-- 2️⃣ Amount spike vs history
amount_spike AS (
    SELECT
        user_id,
        MAX(amount) AS max_amount,
        AVG(amount) AS avg_amount
    FROM base
    WHERE event_type = 'transaction'
    GROUP BY user_id
),

-- 3️⃣ Device & IP switching
device_ip AS (
    SELECT
        user_id,
        COUNT(DISTINCT device_type) AS device_count,
        COUNT(DISTINCT ip_address) AS ip_count
    FROM base
    GROUP BY user_id
),

-- 4️⃣ Refund abuse
refunds AS (
    SELECT
        user_id,
        COUNT(*) AS refund_count
    FROM base
    WHERE event_type = 'refund_requested'
    GROUP BY user_id
)

SELECT
    u.user_id,

    COALESCE(f.failed_login_count, 0) AS failed_logins_10m,
    COALESCE(a.max_amount, 0) AS max_txn,
    COALESCE(a.avg_amount, 0) AS avg_txn,
    COALESCE(d.device_count, 1) AS devices_used,
    COALESCE(d.ip_count, 1) AS ips_used,
    COALESCE(r.refund_count, 0) AS refunds,

    -- 🔥 Final risk decision
    CASE
        WHEN failed_logins_10m >= 5 THEN 'HIGH'
        WHEN max_txn > avg_txn * 3 THEN 'HIGH'
        WHEN devices_used > 2 OR ips_used > 2 THEN 'HIGH'
        WHEN refunds >= 3 THEN 'HIGH'
        ELSE 'LOW'
    END AS fraud_risk

FROM (
    SELECT DISTINCT user_id FROM base
) u
LEFT JOIN failed_logins f ON u.user_id = f.user_id
LEFT JOIN amount_spike a ON u.user_id = a.user_id
LEFT JOIN device_ip d ON u.user_id = d.user_id
LEFT JOIN refunds r ON u.user_id = r.user_id
