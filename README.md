# Enterprise-kafka-datasecops-pipeline

# 🛡️ SecOps Network Logs Producer

A high-throughput, fault-tolerant Python producer script designed to simulate and stream real-time SecOps (Security Operations) network logs to Confluent Cloud Kafka. 

This producer is deployed on a **DigitalOcean Droplet (Ubuntu 24.04)** and runs continuously 24/7, streaming synthetic traffic (including simulated cyber attacks) directly into a Kafka topic for downstream analytics (Snowflake, dbt, Streamlit).

## 📸 Proof of Deployment
- **Infrastructure:** Running 24/7 on a DigitalOcean Droplet (512MB RAM / 1 vCPU).
- **Kafka Cluster:** Successfully streaming to Confluent Cloud (`secops_networks_logs` topic).
- **Process Management:** Running via `python -u producer.py` in a virtual environment.

---

## 🏗️ Architecture & Data Flow

1. **Data Generation:** The script simulates realistic API traffic, differentiating between normal user behavior and potential attacks (e.g., brute force on `/api/v1/login`).
2. **Buffering & Streaming:** Uses `confluent-kafka` to stream JSON payloads to the Confluent Cloud topic.
3. **Local Fallback:** If the Kafka connection fails or the buffer is full, events are safely cached locally in SQLite (`fallback_secops_buffer.db`).

---

## 🧠 Technical Highlights (How Problems are Solved)

This script is built with an **Enterprise-grade** mindset. Here is how the code solves critical streaming problems:

### 1. Zero Data Loss (The Local Fallback Buffer)
*   **Problem:** If the Kafka cluster goes down or the network drops, in-memory messages will be lost, causing data gaps in Snowflake.
*   **Solution:** Implemented a **SQLite local buffer** (`fallback_secops_buffer.db`). If Kafka delivery fails (`delivery_report`), the payload is immediately written to the local SQLite DB. Once Kafka is back online, `flush_local_buffer()` pushes the cached messages to Kafka and deletes them from the local disk.

### 2. Network Resiliency (Circuit Breaker Pattern)
*   **Problem:** If the broker is unreachable at startup, a standard script would crash.
*   **Solution:** The `create_resilient_producer()` function implements an **Exponential Backoff with Jitter** strategy. It keeps retrying the connection without crashing the script, waiting longer between each failed attempt (up to 60 seconds) to prevent overwhelming the broker.

### 3. Guaranteed Delivery & Ordering (Kafka Configurations)
*   **Problem:** High-speed data streaming can sometimes drop messages or send duplicates.
*   **Solution:** The Kafka `conf` dictionary is heavily tuned for safety:
    *   `enable.idempotence=True`: Prevents duplicate messages caused by network retries.
    *   `acks='all'`: Ensures the message is only considered "sent" when all in-sync replicas acknowledge it.
    *   `compression.type='lz4'`: Reduces network bandwidth and storage costs on Confluent Cloud.
    *   `linger.ms=20` & `batch.num.messages=10000`: Batches messages together for much higher throughput.

### 4. Realistic Threat Modeling
*   **Problem:** Generating dummy data doesn't test the system realistically.
*   **Solution:** `generate_secops_event()` introduces an 18% chance of generating an "Attack" event. Attack events spoof malicious IPs (e.g., `185.220.101.x`), use `POST /api/v1/login`, and return `401 Unauthorized`. This allows downstream ML/Streamlit dashboards to actually detect anomalies.

---

## ⚙️ Environment Variables (`.env`)

Create a `.env` file in the root directory with the following Confluent Cloud credentials:

```env
KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxxx.xxxxx.aws.confluent.cloud:9092
KAFKA_API_KEY=your_api_key_here
KAFKA_API_SECRET=your_api_secret_here
```

<img width="1876" height="868" alt="Screenshot 2026-11-29 111801" src="https://github.com/user-attachments/assets/1878231e-03c4-47cd-a4f3-a0031f7d0824" />
<img width="1917" height="722" alt="Screenshot 2026-11-29 110215" src="https://github.com/user-attachments/assets/3a453e29-1be1-4ca7-b849-de05e991cc90" />
<img width="1917" height="871" alt="Screenshot 2026-11-29 111912" src="https://github.com/user-attachments/assets/53f6275f-5b96-40e6-8917-e5b2f22daf22" />
<img width="1902" height="898" alt="Screenshot 2026-11-29 111850" src="https://github.com/user-attachments/assets/6f71065b-e43d-4b7d-b27b-3c1e826a8c09" />




# 🏗️ Snowflake Infrastructure as Code (Terraform)

This directory contains the Infrastructure as Code (IaC) configuration to provision and manage Snowflake resources for the SecOps Data Pipeline. 

By leveraging **Terraform** and **Terraform Cloud**, we eliminate manual configurations in the Snowflake UI, ensuring a reproducible, version-controlled, and automated data warehouse environment.

## 📸 Proof of Automation
- **Terraform Cloud Workspace:** Successfully integrated with GitHub for VCS-driven workflows.
- **Run History:** Multiple successful `plan` and `apply` runs triggered automatically via Git commits.
- **Resources Created:** `SECOPS_WH` (Warehouse), `SECOPS_DB` (Database), and `RAW` (Schema).

---

## 🏗️ Provisioned Snowflake Resources

The `main.tf` file declares the foundational architecture required to ingest data from Kafka:

1. **Snowflake Warehouse (`SECOPS_WH`)**
   - **Size:** `X-SMALL` (Optimized for cost since this is a streaming ingestion pipeline).
   - **Auto-Suspend:** `300 seconds` (Suspends automatically when idle to save credits).
   - **Initially Suspended:** `true` (Prevents unnecessary compute costs upon creation).

2. **Snowflake Database (`SECOPS_DB`)**
   - Central repository for all SecOps network logs and analytical models.
   - Comment: *"Database for real-time Kafka network security logs and analytics"*.

3. **Snowflake Schema (`RAW`)**
   - The landing zone for the raw JSON data streaming in from Confluent Cloud Kafka.
   - Isolating raw data ensures that transformations (via dbt) don't impact raw ingestion.

---

## 🧠 Technical Highlights (How Problems are Solved)

### 1. The Problem of Manual Infrastructure
*   **Problem:** Manually clicking through the Snowflake UI to create warehouses, databases, and schemas is error-prone, slow, and hard to replicate across Dev/Prod environments.
*   **Solution:** Using Terraform to define the desired state. If a resource is accidentally deleted, running `terraform apply` will recreate it exactly as it was.

### 2. Cost Optimization
*   **Problem:** Snowflake credits are expensive. If a warehouse is left running, it drains the budget.
*   **Solution:** The `auto_suspend` is explicitly set to `300` seconds, and `initially_suspended` is `true`. This guarantees that the warehouse only runs when queries are actively being executed.

### 3. Secure State Management & CI/CD
*   **Problem:** Local `.tfstate` files can be lost or corrupted, and storing passwords locally is a security risk.
*   **Solution:** Integrated with **Terraform Cloud** (`providers.tf`). The state is securely stored in the cloud, and all sensitive variables (like `snowflake_password`) are marked as `sensitive = true` and injected via Terraform Cloud variables, not hardcoded.

---

## 📂 File Structure

```text
terraform/
├── main.tf          # Core resource definitions (DB, Schema, Warehouse)
├── providers.tf     # Terraform Cloud config and Snowflake provider requirements
├── variables.tf     # Input variables for Snowflake credentials
└── .gitignore       # Ensures sensitive files and state are not pushed to Git

```

<img width="1917" height="907" alt="Screenshot 2026-11-29 113243" src="https://github.com/user-attachments/assets/db98898c-444e-4801-b55f-72c6a57234e4" />
<img width="1911" height="811" alt="Screenshot 2026-11-29 113025" src="https://github.com/user-attachments/assets/3399a735-c6f6-47e2-8aa9-6f897deee2e1" />
<img width="1915" height="817" alt="Screenshot 2026-11-29 112945" src="https://github.com/user-attachments/assets/689ef7d7-d8c2-4a67-8fe7-57b736487080" />



# ⚡ SecOps Data Orchestration: Kafka to Snowflake Pipeline

This module contains the orchestration logic to extract real-time network security logs from **Confluent Cloud Kafka** and load them into the **Snowflake RAW layer**. 

Originally designed to run on Prefect Cloud, the orchestration layer was successfully migrated to **GitHub Actions** to overcome cloud environment limitations (IMDS token resolution failures) and achieve a highly reliable, zero-cost, scheduled ETL pipeline.

---

## 📸 Proof of Execution
- **Orchestration:** Automated runs via GitHub Actions (Scheduled every 30 mins).
- **Throughput:** Successfully consuming and loading **100,000 micro-batch records** per run.
- **Data Integrity:** Kafka offsets are strictly committed *only after* Snowflake transactions succeed.

---

## 🧠 Engineering Challenges & Solutions

### 1. The Prefect Cloud to GitHub Actions Migration
*   **The Problem:** The pipeline was initially orchestrated using Prefect Cloud. However, during execution, the runner faced a critical failure: `FailedToLoadToken (ServiceError: TokenError)`. The Prefect agent running in the cloud environment could not resolve the IMDS session token, causing authentication failures and pipeline crashes.
*   **The Solution:** We decoupled the pipeline from Prefect Cloud and migrated the orchestration to **GitHub Actions**. We retained the `@flow` and `@task` decorators for local logging and structure, but utilized GitHub Actions' robust `cron` scheduling. This eliminated cloud-proxy authentication issues and provided a transparent, easily debuggable CI/CD workflow.

### 2. Exactly-Once / At-Least-Once Delivery (Zero Data Loss)
*   **The Problem:** If Kafka commits the message offset *before* Snowflake successfully writes the data, and the Snowflake connection drops, that data is lost forever.
*   **The Solution:** In `secops_pipeline_flow.py`, we configured `enable.auto.commit: False`. The script consumes a batch of up to 100,000 messages, writes them to Snowflake via a single `executemany` transaction, and **only then** manually commits the Kafka offsets using `consumer.commit(asynchronous=False)`. If Snowflake fails, the Kafka offsets are not committed, ensuring the next run picks up the exact same data.

### 3. Environment-Agnostic Secret Management
*   **The Problem:** Prefect uses Blocks for secrets, while GitHub Actions uses Environment Variables. Hardcoding logic for one breaks the other.
*   **The Solution:** The `get_secret_value()` helper function provides a fallback mechanism. It first attempts to load the secret from Prefect (`Secret.load()`), and if it fails (like in GitHub Actions), it gracefully falls back to `os.environ`. This makes the code fully portable across any environment.

### 4. High-Volume Micro-Batching
*   **The Problem:** Streaming millions of records row-by-row to Snowflake is slow and expensive (high compute credit usage).
*   **The Solution:** The `consume_kafka_batch` task aggregates data into batches of 100,000 messages. It then uses `executemany` and Snowflake's `PARSE_JSON` function to bulk-insert the JSON payloads into the `VARIANT` column. This drastically reduces query compilation time and warehouse compute costs.

---

## 🏗️ Pipeline Architecture

1. **Extract:** `consume_kafka_batch` connects to Confluent Cloud using SASL/SSL, polls up to 100k messages, and enriches them with Kafka metadata (partition, offset, ingestion timestamp).
2. **Transform (Light):** Converts raw byte strings to JSON dictionaries.
3. **Load:** `load_to_snowflake` establishes a connection to Snowflake, ensures the RAW table exists, and bulk-inserts the data using `PARSE_JSON`.
4. **Commit:** Kafka offsets are committed synchronously.
5. **Schedule:** GitHub Actions triggers the `python flows/secops_pipeline_flow.py` script automatically every 30 minutes.

---

## 📂 File Structure

```text
├── flows/
│   └── secops_pipeline_flow.py   # Core Prefect/Kafka/Snowflake logic
├── .github/
│   └── workflows/
│       └── secops_pipeline.yml   # GitHub Actions CI/CD definition
└── requirements.txt              # prefect, confluent-kafka, snowflake-connector-python
```

<img width="1905" height="882" alt="Screenshot 2026-11-29 120749" src="https://github.com/user-attachments/assets/376148ae-5574-4d0d-a570-bde59d85371c" />
<img width="1903" height="885" alt="Screenshot 2026-11-29 113703" src="https://github.com/user-attachments/assets/4a794a67-7fd6-4b57-bd04-d83bd4a85a16" />



# 🔄 dbt Data Transformation & Snowflake Modeling

This repository module contains the **dbt (data build tool)** project responsible for transforming raw JSON network logs into analytics-ready and machine-learning-ready datasets. 

The project follows the industry-standard **Medallion Architecture (Staging → Intermediate → Marts)** to ensure modularity, testability, and maintainability. It is orchestrated via **dbt Cloud** and runs on a schedule to keep Snowflake updated with the latest streaming data.

## 🏗️ Data Lineage & Architecture

The data flows through three distinct layers within Snowflake:

1. **Source Layer (`SECOPS_DB.RAW`):** Raw JSON payloads ingested from Kafka.
2. **Staging Layer (`stg_secops_network_logs`):** Flattens and casts the JSON `VARIANT` into structured SQL columns.
3. **Intermediate Layer (`int_secops_network_events_enriched`):** Deduplicates records, applies complex business logic, and categorizes endpoints/status codes.
4. **Marts Layer:** Creates highly optimized, aggregated tables for dashboards and Machine Learning:
   - `marts_secops_hourly_traffic_summary`
   - `marts_secops_ip_threat_profile`
   - `marts_secops_minutes_anomaly_faetures`

---

## 🧠 Technical Highlights & Engineering Solutions

### 1. Handling Streaming Data (Deduplication)
*   **Problem:** Kafka guarantees "at-least-once" delivery, meaning duplicate events can sometimes land in Snowflake.
*   **Solution:** In `int_secops_network_events_enriched.sql`, we use a Window Function to deduplicate records by keeping only the latest event.
```
row_number() over(
    partition by event_id
    order by event_timestamp desc, kafka_offset desc
) as row_num
-- Then we filter: WHERE row_num = 1
```

2. Robust Data Enrichment

· Solution: The intermediate model categorizes raw data into meaningful business buckets using CASE statements. For example, it flags is_sensitive_endpoint (if the endpoint is /admin or /login), calculates latency_tier, and flags is_failed_login (if endpoint is login and status is 401).

3. Advanced Feature Engineering for ML

· Problem: The dashboard needs to detect anomalies (e.g., sudden spikes in traffic or latency).
· Solution: The marts_secops_minutes_anomaly_faetures model acts as a Feature Store. It uses Snowflake's advanced Window Functions to calculate Rolling 15-Minute Baselines.

```sql
-- Calculate rolling average and standard deviation
avg(total_events) over (
    order by minute_ts
    rows between 15 preceding and 1 preceding
) as rolling_15m_avg_events,

-- Calculate Z-Score for traffic spikes
coalesce(
    (total_events - rolling_15m_avg_events) / nullif(rolling_15m_stddev_events, 0), 0
) as traffic_z_score
```

This allows the Streamlit dashboard to easily identify anomalies with statistical confidence.

4. Data Quality & CI/CD (Testing)

· Problem: Bad data entering the marts layer will break downstream dashboards.
· Solution: Implemented strict schema tests in marts_secops.yml. The pipeline enforces unique and not_null constraints on critical fields (e.g., event_hour, source_ip, traffic_z_score).
· Result: 20/20 tests passing on every dbt build, ensuring 100% data reliability.

---

📂 Project Structure

```text
models/
├── staging_model_secops/
│   └── stg_secops_network_logs.sql      # JSON parsing & type casting
├── INTERMEDIATES/
│   └── int_secops_network_events_enriched.sql # Deduplication & business logic
├── marts/
│   ├── marts_secops_hourly_traffic_summary.sql # Hourly aggregates
│   ├── marts_secops_ip_threat_profile.sql      # IP-level security profiling
│   ├── marts_secops_minutes_anomaly_faetures.sql # ML feature store (Z-scores)
│   └── marts_secops.yml                 # Schema tests & documentation for marts
└── secops_source.yml                    # Source definitions (RAW schema)
```

---

⚙️ Orchestration & Scheduling (dbt Cloud)

The dbt project is fully integrated with dbt Cloud:

· Git Integration: Linked to the mr-Anas-tech-patch-1 branch for development and main for production.
· Scheduled Jobs: A scheduled job (secops_data_pipeline_job_cron) runs automatically to refresh the models as new data arrives from Kafka.
· Observability: The dbt Cloud dashboard shows a 100% success rate with recent runs completing in under 20 seconds.

Running the Pipeline Locally

If you want to execute the dbt models manually from your local machine:

```bash
# Install dbt-snowflake
pip install dbt-snowflake

# Test connection to Snowflake
dbt debug

# Run all models and tests
dbt build --full-refresh

# Run only specific models (e.g., anomaly features)
dbt run --select marts_secops_minutes_anomaly_faetures
```



<img width="1872" height="887" alt="Screenshot 2026-11-29 130607" src="https://github.com/user-attachments/assets/cc60dc46-7bab-4191-a602-c98ae63cb234" />




https://github.com/user-attachments/assets/5fa26bf9-75e2-40ab-962a-47aa94cfdb65



