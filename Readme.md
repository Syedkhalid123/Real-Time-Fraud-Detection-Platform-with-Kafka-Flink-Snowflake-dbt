# 🚀 Real-Time Fraud Detection Platform  
**Kafka → Flink → S3 → Snowflake → dbt**

A production-grade real-time fraud detection and analytics platform built using modern data engineering technologies.

---

## 🧠 What this project does

This platform:
- Generates realistic banking events (logins, transactions, refunds, failures)
- Streams them in real-time using Kafka
- Detects fraud patterns using Apache Flink
- Stores curated data in AWS S3
- Loads data into Snowflake automatically using Snowpipe
- Builds a Fraud Data Warehouse using dbt
- Produces business-ready fraud analytics tables

---

## 🏗️ High-Level Architecture

Kafka → Flink → S3 → Snowpipe → Snowflake → dbt → Fraud Data Warehouse

---

## 🧩 Technologies Used

- Kafka – event streaming  
- Apache Flink – real-time fraud detection  
- AWS S3 – curated data lake  
- Snowflake – cloud data warehouse  
- Snowpipe – automated ingestion  
- dbt – analytics & warehouse modeling  
- Python – event generation & streaming  

---

## 📡 Event Types

The system processes:
- user_login  
- transaction  
- payment_failed  
- refund_requested  

Each event includes:
event_id, session_id, user_id, event_time, amount, currency, merchant_id, payment_method, device_type, os, ip_address, country, city, source, schema_version

---

## ⚠️ Fraud Rules (Flink)

An event is marked as fraud if:
- amount > 50,000  
- event_type is payment_failed  
- event_type is refund_requested  
- user generates too many events in a short time  

Fraud events go to:
s3://project-3-fraud-platform/curated/fraud_events/

Valid events go to:
s3://project-3-fraud-platform/curated/valid_events/

---

## 🗄️ Snowflake Ingestion

Snowpipe loads S3 data into:
- VALID_EVENTS_RAW
- FRAUD_EVENTS_RAW

Streams track new data:
- VALID_EVENTS_RAW_STREAM
- FRAUD_EVENTS_RAW_STREAM

Tasks move them into:
- VALID_EVENTS
- FRAUD_EVENTS

---

## 🧱 Data Warehouse (dbt)

dbt builds analytics models:

### Staging
- stg_valid_events  
- stg_fraud_events  

### Dimensions
- dim_users  
- dim_devices  
- dim_merchants  

### Facts
- fact_events  
- fact_fraud_events  

### Marts
- user_fraud_profile  
- high_risk_users  
- daily_fraud_summary  
- transaction_velocity  

These answer:
- Who is risky?
- How much money is exposed?
- Is fraud increasing today?

---

## ▶️ How to Run

1. Enable swap memory  
2. Start Kafka  
3. Start Flink  
4. Run producer  
5. Run Flink job  
6. Snowpipe auto-loads to Snowflake  
7. Run dbt  

```bash
dbt run
