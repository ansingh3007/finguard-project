# FinGuard — Real-Time Streaming Fraud Detection

An end-to-end streaming fraud detection pipeline built on Databricks Lakeflow Spark Declarative Pipelines — ingesting live transaction data via Kafka, matching it against a fraud watchlist in real time with watermarked stream-stream joins, and firing email alerts on detected fraud and high-value transactions.

## Architecture

```
Kafka (Confluent Cloud)              Fraud Watchlist (CSV → JSON → Auto Loader)
        │                                        │
        ▼                                        ▼
transactions_bronze.py               fraud_watchlist_bronze.py
        │                                        │
        ▼                                        ▼
transaction_silver.py                fraud_watchlist_silver.py
   (schema parsing +                    (cleaning, normalization)
    quality expectations)
        │                                        │
        └──────────────┬─────────────────────────┘
                        ▼
              fraud_card_alert.py
     (watermarked stream-stream join:
      transactions ⋈ fraud_watchlist ⋈ customers)
                        │
                        ▼
        fraud_card_alert_email_notifier.py
           (foreach_batch email sink)
```

A parallel path handles high-value transaction alerts and rolling transaction-count aggregates off the same silver layer.

## Medallion Layers

| Layer | Table | What it does |
|---|---|---|
| **Bronze** | `finguard.bronze.transactions` | Raw Kafka stream, parsed key/value/metadata |
| **Bronze** | `finguard.bronze.fraud_watchlist` | Auto Loader JSON ingestion of watchlist entries |
| **Silver** | `finguard.silver.transactions` | Schema-parsed transaction fields with data-quality expectations (`expect_or_drop` on transaction/customer/card/merchant IDs, `expect` on positive amount) |
| **Silver** | `finguard.silver.fraud_watchlist` | Uppercased/normalized watchlist fields, timestamp parsing |
| **Silver** | `finguard.silver.customers` | Cleaned customer profile data |
| **Gold** | `finguard.gold.fraud_card_alert` | Watermarked stream-stream join matching live transactions against the fraud watchlist by card number, enriched with customer detail |
| **Gold** | `finguard.gold.high_value_transactions_alert` | Transactions exceeding a customer's configured spending limit |
| **Gold** | `finguard.gold.transaciton_count_by_minute` | Tumbling 1-minute window transaction counts |
| **Gold** | `finguard.gold.transaciton_count_by_minute_sliding_window` | Sliding 5-minute window (1-minute slide) transaction counts |

## Key Technical Details

- **Watermarked stream-stream joins** — `fraud_card_alert.py` joins two independent streaming sources (transactions and fraud watchlist) with 5-minute watermarks on each side, handling late-arriving data without unbounded state growth
- **Tumbling vs. sliding windows** — both aggregation patterns implemented side by side over the same watermarked stream, for direct comparison of non-overlapping vs. overlapping window semantics
- **Data quality gates** — Lakeflow `@dp.expect_or_drop` / `@dp.expect` decorators enforce non-null keys and positive transaction amounts at the silver layer, before any alert logic runs
- **Real-time alerting via `foreach_batch_sink`** — both notifier pipelines read from a gold-layer alert table and dispatch HTML email alerts per micro-batch, with masked card numbers and a structured incident summary
- **Secrets management** — all credentials (Kafka, Gmail) are stored in a Databricks secret scope (`finguard-scope`) and retrieved via `dbutils.secrets.get(...)`; nothing is hardcoded in the pipeline code

## Project Structure

```
finguard-project/
├── finguard_streaming/
│   ├── bronze/
│   │   ├── transactions_bronze.py
│   │   └── fraud_watchlist_bronze.py
│   ├── silver/
│   │   ├── fraud_watchlist_silver.py
│   │   └── transaction_silver.py
│   ├── gold/
│   │   ├── fraud_card_alert.py
│   │   ├── high_value_transactions_alert.py
│   │   ├── transaciton_count_by_minute.py
│   │   └── transaciton_count_by_minute_sliding_window.py
│   └── alert/
│       ├── fraud_card_alert_email_notifier.py
│       └── high_value_transaction_email_notifier.py
├── finguard_customers_silver_ingestion/transformations/
│   └── customers_silver.py
├── fraud_watchlist_file_generator/
│   ├── fraud_watchlist.csv
│   └── fraud_watchlist_data_generator.py
├── 01_kafka_streaming_test.py       # Kafka batch/streaming smoke test
├── 02_Setup_Secret_Scope.py         # Provisions the Databricks secret scope
├── 03_Send_Email.py                 # Gmail SMTP configuration test
└── 04_Autoloader_test.py            # Auto Loader ingestion smoke test
```

## Setup

**1. Confluent Cloud (or any Kafka-compatible broker)**

Create a topic for transaction events and get a bootstrap server URL + API key/secret.

**2. Databricks secret scope**

Set the required environment variables locally, then run `02_Setup_Secret_Scope.py` to provision the scope and store credentials:

```bash
export KAFKA_BOOTSTRAP_SERVERS="your-cluster.region.provider.confluent.cloud:9092"
export KAFKA_API_KEY="your_kafka_api_key"
export KAFKA_API_SECRET="your_kafka_api_secret"
export KAFKA_TOPIC="credit_card_transaction"
export GMAIL_APP_PASSWORD="your_gmail_app_password"
```

**3. Email alerting**

Set the alert sender/recipient addresses:

```bash
export ALERT_EMAIL_FROM="your_alerts_email@example.com"
export ALERT_EMAIL_TO="your_test_recipient@example.com"
export FRAUD_ALERT_EMAIL_FROM="your_fraud_alerts_email@example.com"
```

**4. Fraud watchlist source data**

```bash
export FRAUD_WATCHLIST_CSV_PATH="/Workspace/Users/<your-databricks-user>/finguard_project/fraud_watchlist_file_generator/fraud_watchlist.csv"
```

Run `fraud_watchlist_data_generator.py` to convert the CSV into individual JSON files picked up by Auto Loader.

**5. Deploy the pipeline**

Run the bronze → silver → gold notebooks as a Lakeflow Declarative Pipeline in Databricks, in dependency order (bronze first, then silver, then gold). The alert notifier notebooks can run as separate scheduled jobs or as part of the same pipeline.

## Tech Stack

- **Streaming:** Apache Kafka (Confluent Cloud), Spark Structured Streaming
- **Orchestration:** Databricks Lakeflow Spark Declarative Pipelines, Auto Loader
- **Storage:** Delta Lake, Unity Catalog (medallion architecture)
- **Alerting:** Gmail SMTP via `foreach_batch_sink`
- **Governance:** Databricks Secrets API

## Notes

This project's fraud watchlist and customer data are synthetic, generated for demonstration purposes. The Confluent Cloud trial cluster used during development has since expired — a new Kafka-compatible broker (Confluent Cloud free/paid tier, or self-hosted Kafka) is required to run the streaming ingestion live.
