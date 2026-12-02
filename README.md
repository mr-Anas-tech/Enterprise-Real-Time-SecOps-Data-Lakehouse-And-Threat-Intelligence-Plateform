# Enterprise-Real-Time-SecOps-Data-Lakehouse-And-Threat-Intelligence-Plateform

```mermaid

flowchart TB

    subgraph INGEST["1. REAL-TIME DATA GENERATION"]
        A["Python SecOps Logs Producer"]
        B["Synthetic Network Traffic"]
        C["Attack Simulation<br/>Brute Force · Credential Stuffing"]
        D[("SQLite Fallback Buffer")]
        B --> A
        C --> A
        A -.-> D
    end

    subgraph STREAM["2. EVENT STREAMING"]
        E[("Confluent Cloud Kafka<br/>secops_networks_logs")]
        A --> E
        D -.-> E
    end

    subgraph ORCH["3. DATA ORCHESTRATION"]
        F["GitHub Actions<br/>30-Minute Schedule"]
        G["Python Kafka Consumer"]
        H["Micro-Batch Processing<br/>Up to 100K Records"]
        I["Manual Offset Commit<br/>After Snowflake Transaction"]
        E --> F --> G --> H --> I
    end

    subgraph WAREHOUSE["4. CLOUD DATA WAREHOUSE"]
        J[("Snowflake")]
        K[("SECOPS_DB")]
        L[("RAW Schema<br/>JSON VARIANT")]
        I --> J --> K --> L
    end

    subgraph TRANSFORM["5. ANALYTICS ENGINEERING · DBT CLOUD"]
        M["STAGING<br/>stg_secops_network_logs"]
        N["INTERMEDIATE<br/>Deduplication & Enrichment"]
        O["MARTS / FEATURE STORE"]
        P["Hourly Traffic Summary"]
        Q["IP Threat Profile"]
        R["Minute Anomaly Features"]

        L --> M --> N --> O
        O --> P
        O --> Q
        O --> R
    end

    subgraph INTELLIGENCE["6. SECURITY INTELLIGENCE & ML"]
        S["Rule-Based Threat Engine"]
        T["Isolation Forest<br/>Unsupervised ML"]
        U["ML + Rules Consensus Engine"]
        V["Threat Scores & Anomaly Classification"]

        P --> S
        Q --> S
        R --> S
        R --> T
        S --> U
        T --> U
        U --> V
    end

    subgraph SOC["7. SOC COMMAND CENTER · STREAMLIT"]
        W["Security Operations Dashboard"]
        X["Hourly Traffic Monitoring"]
        Y["IP Threat Intelligence"]
        Z["Minute-Level Threat Detection"]
        AA["ML Anomaly Detection"]
        AB["Groq AI Security Assistant"]
        AC["Automated PPTX Reports"]
        AD[("Parquet Offline Fallback")]

        V --> W
        W --> X
        W --> Y
        W --> Z
        W --> AA
        W --> AB
        W --> AC
        W -.-> AD
    end

    subgraph INFRA["8. INFRASTRUCTURE AS CODE & CI/CD"]
        AE["Terraform"]
        AF["Terraform Cloud"]
        AG["GitHub VCS Integration"]
        AE --> AF
        AG --> AF
        AF -.-> J
    end

    classDef ingestion fill:#123B55,stroke:#21B5E8,color:#FFFFFF
    classDef streaming fill:#164B69,stroke:#35C7EF,color:#FFFFFF
    classDef warehouse fill:#254B72,stroke:#65A9E8,color:#FFFFFF
    classDef transform fill:#28543F,stroke:#54C98B,color:#FFFFFF
    classDef intelligence fill:#493B70,stroke:#A78BFA,color:#FFFFFF
    classDef dashboard fill:#70451D,stroke:#F5B84B,color:#FFFFFF
    classDef infra fill:#414B56,stroke:#AAB7C4,color:#FFFFFF

    class A,B,C,D ingestion
    class E,F,G,H,I streaming
    class J,K,L warehouse
    class M,N,O,P,Q,R transform
    class S,T,U,V intelligence
    class W,X,Y,Z,AA,AB,AC,AD dashboard
    class AE,AF,AG infra

```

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



# 📊 Part 5: Data Analysis & Exploratory Insights

To ensure the Streamlit dashboard logic was built on validated data, an extensive Exploratory Data Analysis (EDA) was performed using **Google Colab**. This phase involved connecting directly to Snowflake, running data quality checks (nulls and duplicates), and calculating baseline metrics before visualizing the data.

Below is the detailed breakdown of the insights derived from each dashboard page.

---

## Page 1: Hourly Traffic Summary

### 🎯 Objective
To monitor the hourly volume of network traffic, understand the distribution of HTTP status codes, and analyze the impact of high traffic on server response times.

### 🧪 Data Quality & Validation (Colab EDA)
Before generating visualizations, the `hourly_df` was validated:
*   **Duplicates:** `0` duplicates found.
*   **Null Values:** `0` nulls found across critical columns (e.g., `success_2xx_count`, `failed_login_attempts_count`).
*   **Baseline Statistics:** The dataset contains **211 hourly records** with an average of **63,535 events per hour**. The maximum traffic recorded in a single hour was **73,832 events**.

### 📈 Key Findings & Chart Interpretations

#### 1. Hourly Event Volume & Failed Login Intensity
*   **What the Chart Shows:** A bar chart plotting `total_events` over time, where the color intensity represents `failed_login_attempts_count`. 
*   **Interpretation:** There is a massive, sustained yellow block from Nov 23 to Nov 29. This indicates a **continuous high volume of failed logins** (averaging ~11,438 per hour) occurring concurrently with peak traffic (70k+ events). 
*   **Security Implication:** The correlation between high traffic and high failed logins suggests sustained automated bot activity or a large-scale brute-force attack targeting the system during this period.

#### 2. Traffic Volume vs. Average Server Response Time
*   **What the Chart Shows:** A scatter plot correlating `total_events` (X-axis) with `avg_response_time_ms` (Y-axis), with bubble color representing `slow_response_count`.
*   **Interpretation:** As traffic scales from 0 up to 70,000+ events, the average server response time remains remarkably stable, hovering around **240ms to 250ms** (with a max of ~254ms). The yellow clusters (high slow responses) appear at the far right (highest traffic).
*   **Infrastructure Implication:** The server is handling high loads efficiently without exponential degradation in performance. However, the slight increase in latency (and slow response counts) at peak volumes indicates that the infrastructure is nearing its upper limits.

#### 3. Hourly HTTP Status Breakdown (2xx vs 3xx vs 4xx)
*   **What the Chart Shows:** A stacked bar chart visualizing the distribution of HTTP responses (Success 2xx, Redirect 3xx, Client Error 4xx).
*   **Interpretation:** On average, **65.6% of requests are successful (2xx)**, while a significant **17.9% result in Client Errors (4xx)**. The visual shows a steady "green" band of 4xx errors that never disappears.
*   **Security Implication:** The consistent 17.9% 4xx error rate perfectly aligns with the 17.9% failed login rate. This means unauthorized access attempts or bad requests are a constant baseline in the environment, not just isolated incidents.

### 💡 Business Impact & Recommendations
1.  **Rate Limiting:** Because failed logins consistently make up ~18% of all traffic, implementing strict rate limiting on the `/api/v1/login` endpoint is highly recommended to block brute-force bots.
2.  **Auto-Scaling:** While the server is currently stable at 70k events/hour, the rising latency at peak loads suggests that a horizontal auto-scaling policy (adding more instances) should be triggered if traffic exceeds 75k events/hour.
3.  **WAF (Web Application Firewall):** The persistent 4xx errors indicate automated probing. Deploying a WAF to block known malicious IPs at the edge would reduce the server's processing load.


## Page 2: IP Threat Profile

### 🎯 Objective
To profile source IPs, identify the geographical origin of threats, and distinguish between normal users and automated attack bots based on their behavior (failed logins, sensitive endpoint targeting, and response times).

### 🧪 Data Quality & Behavioral Insights (Colab EDA)
The exploratory analysis of the IP dataset (`1,401` unique IPs) revealed a staggering anomaly in user behavior:
*   **The Binary Behavior:** Out of 1,401 IPs, **1,146 IPs (81.8%)** had a 0% failed login rate, while **255 IPs (18.2%)** had a **100% failed login rate**. There were *zero* IPs in between.
*   **Security Implication:** Real human users occasionally mistype passwords, resulting in a mix of successful and failed logins. A 100% failure rate is the definitive signature of an **automated brute-force script** or credential-stuffing bot.

### 📈 Key Findings & Chart Interpretations

#### 1. Top Countries by Total Requests & Failed Logins
*   **What the Chart Shows:** A bar chart comparing total requests from different countries, with the color intensity representing failed logins.
*   **Interpretation:** **Russia (RU)** completely dominates the chart. It accounts for 445 unique IPs and generates over **4 Million total requests**, resulting in over **2.4 Million failed logins**. In stark contrast, normal traffic from Germany, the US, Pakistan, China, and the UK generates 0 failed logins. 
*   **Security Implication:** The attack is highly geo-located. The threat actors are likely operating from Russian IP ranges (specifically `185.220.101.x` subnets).

#### 2. Top 15 High-Risk IPs (Failed Logins & Admin Hits)
*   **What the Data Shows:** The top 15 IPs, all originating from Russia (e.g., `185.220.101.75`, `185.220.101.91`), each made around 9,000+ requests.
*   **Interpretation:** **100% of their requests were failed logins.** Furthermore, their `admin_endpoint_hits` is `0`, but their `sensitive_endpoint_count` is exactly equal to their total requests. This means they are exclusively hammering the authentication endpoint (`/api/v1/login`) and ignoring the admin panels.

#### 3. IP Threat Profile: Failed Logins vs. Avg Response Time
*   **What the Chart Shows:** A scatter plot with Failed Logins on the X-axis and Average Response Time on the Y-axis.
*   **Interpretation:** There is a massive cluster of normal IPs at `0` failed logins (with ~150ms response times). However, the malicious Russian IPs are clustered at the far right (~9,000 failed logins). 
*   **Infrastructure Impact:** Notice how the malicious IPs have a much higher average response time (**~800ms to 900ms**). This is because the server is expending significant compute resources to process these millions of malicious authentication requests, causing artificial latency.

#### 4. Admin Endpoint Hits vs. Sensitive Endpoint Ratio
*   **What the Chart Shows:** Scatter plot comparing admin hits to the ratio of sensitive endpoints hit.
*   **Interpretation:** The normal traffic hits admin routes. But there is a distinct outlier (the blue dot at 100% ratio, 0 admin hits) — this represents the Russian botnet. They are laser-focused on one target: the login API.

### 💡 Business Impact & Recommendations
1.  **Immediate IP Blocking (WAF/Firewall):** The `185.220.101.x` subnet must be immediately blocked at the firewall or Web Application Firewall (WAF) level. These are known malicious IPs (often associated with TOR exit nodes or compromised servers).
2.  **Geo-Blocking Policy:** If the business has no legitimate users in Russia, implementing a geo-block for Russian IPs on the `/api/v1/login` endpoint will instantly eliminate 2.4 million malicious requests.
3.  **CAPTCHA Implementation:** Because the attack relies on automated scripts, introducing a CAPTCHA (like reCAPTCHA v3) on the login page will break the bot's ability to authenticate.
4.  **Infrastructure Cost Savings:** Blocking these IPs will significantly reduce server load, lower the average response time from 900ms back to ~150ms, and potentially save thousands of dollars in cloud compute/bandwidth costs.

## Page 3: Minute Anomaly Features & Threat Engine

### 🎯 Objective
To move beyond hourly summaries and perform minute-by-minute anomaly detection. This page uses a custom rule-based threat engine and rolling 15-minute baselines to identify specific attack patterns (like Brute Force or Admin Recon) and detect sustained security incidents.

### 🧪 Data Quality & Behavioral Insights (Colab EDA)
The minute-level marts (`12,243` monitored minutes) revealed a very interesting correlation:
*   **The Perfect Correlation:** The `failed_login_count` and `error_4xx_count` have the exact same mean (`197.14`), standard deviation (`40.69`), and max (`335`). 
*   **Security Implication:** This mathematically proves that **100% of the 4xx client errors are occurring due to failed logins**. The attackers are not hitting broken links (404) or invalid endpoints; they are exclusively targeting the authentication API.

### 📈 Key Findings & Chart Interpretations

#### 1. Executive KPI Metrics
*   **Monitored Minutes:** 12,243 minutes analyzed.
*   **High Threat (≥85):** 34 minutes crossed the critical threat score of 85.
*   **Sustained Episodes:** 32 distinct episodes (windows of consecutive high-threat minutes) were detected.
*   **Peak Threat Score:** The highest risk minute scored a staggering **98.4/100**.
*   **Max Traffic Spike:** Traffic spiked to **9.18x** above the 15-minute rolling baseline at its peak.

#### 2. Attack Pattern Breakdown (Rule Engine)
*   **What the Chart Shows:** A horizontal bar chart categorizing the minutes into specific attack signatures based on custom `CASE WHEN` logic.
*   **Interpretation:** 
    *   **Distributed Credential Stuffing (347 mins):** The dominant attack pattern. High failed-login rates and high unique IPs confirm a botnet attack.
    *   **Stealth Admin Recon (135 mins):** Attackers probing admin endpoints (`/admin`) with low overall traffic to avoid detection.
    *   **Latency / Resource Execution (8 mins):** Minutes where the server was severely overwhelmed.
    *   **Targeted Brute Force (1 min):** A single IP hammering the login endpoint at a massive rate.

#### 3. Threat Score & Incident Threshold (85)
*   **What the Chart Shows:** A timeline where the combined threat score (based on login failure rate, admin hits, and spikes) is plotted against the 85-point threshold.
*   **Interpretation:** There is a massive, sustained plateau of high threat scores starting from **Nov 23, 2026**. This indicates that the system was under a continuous, aggressive cyber-attack for days. Prior to Nov 23, there were brief spikes, but the attack became persistent and severe from Nov 23 onwards.

#### 4. Events vs. Rolling 15m Average
*   **What the Chart Shows:** Actual events per minute vs. the rolling 15-minute average.
*   **Interpretation:** Before Nov 23, the system was handling roughly ~500 events/minute. On Nov 23, there is a distinct "step-up" in the baseline where traffic jumps to **~1100 events/minute**. This directly correlates with the start of the sustained credential stuffing attack seen in the Threat Score chart.

#### 5. Top 10 Highest Threat Minutes & Sustained Episodes
*   **What the Data Shows:** The highest threat minute occurred on `2026-11-18 15:08` (Score: 98.4). However, the "Sustained Episodes" table shows a continuous back-to-back attack on `2026-11-19 11:35` lasting 2 minutes with a peak score of 97.7.
*   **Interpretation:** Single spikes (like 1 minute of resource execution) are bad, but the **Sustained Episodes (32 total)** are the real threat. They show the attacker's persistence and require immediate firewall intervention.

### 💡 Business Impact & Recommendations
1.  **Automated SIEM Alerts:** The dashboard proves that `failed_login_count` is the primary driver of threat. An automated alert should be sent to the SOC (Security Operations Center) if the threat score stays above 85 for more than 3 consecutive minutes.
2.  **Dynamic Rate Limiting:** Since the rolling average clearly shows a step-up from 500 to 1100 events/min (due to bots), the API Gateway should be configured to automatically throttle traffic when the `traffic_spike_ratio` exceeds 2.0x.
3.  **Honeypots for Recon:** The "Stealth Admin Recon" pattern (135 mins) shows attackers are probing `/admin` routes. Deploying a honeypot on the admin endpoints will allow the security team to identify and permanently block these sophisticated attackers.


## Page 4: ML Anomaly Detection (Unsupervised Learning)

### 🎯 Objective
To move beyond static rule-based thresholds and use Unsupervised Machine Learning to detect complex, multi-dimensional anomalies. This page uses an **Isolation Forest** model to score every minute based on 11 different features (traffic, latency, error rates, etc.) and compares it against the rule-based threat engine.

### 🧠 Methodology & Engineering Solutions
*   **Algorithm:** `IsolationForest` (from scikit-learn) with `RobustScaler` to handle extreme outliers without skewing the model.
*   **Interactive Sensitivity (Contamination Rate):** Implemented an interactive Streamlit slider (1% to 15%). 
    *   **At 2% (Strict):** Flags only 245 extreme anomalies.
    *   **At 5% (Balanced):** Flags 613 anomalies.
    *   **At 15% (Sensitive):** Flags 1,837 anomalies, catching even subtle multi-metric shifts.
*   **Consensus Engine:** The application doesn't just trust the ML model blindly. It categorizes detections into:
    *   `Both ML & Rules Flagged` (Highest priority)
    *   `ML-Only Subtle Anomaly` (Complex patterns rules missed)
    *   `Rule-Only High Threat` (Known signatures)

### 📈 Key Findings & Chart Interpretations

#### 1. ML Anomaly Score Timeline & Detected Outlier Minutes
*   **What the Chart Shows:** A time-series plot of the ML Anomaly Score (0-100) with white markers indicating flagged anomalous minutes.
*   **Interpretation:** The model detects massive, sustained anomalous behavior starting from **Nov 23, 2026**. Before this date, there are isolated spikes, but from Nov 23 onwards, the baseline itself has shifted, causing the ML model to flag a dense cluster of minutes. This perfectly aligns with the "step-up" in traffic seen on Page 3.

#### 2. Rule Threat Score vs. ML Anomaly Score (Scatter Plot)
*   **What the Chart Shows:** A comparative scatter plot to see where ML and Rules agree or disagree.
*   **Interpretation:** 
    *   There is a dense vertical band on the left (Rule Score ~0, ML Score ~100). These are **"ML-Only Subtle Anomalies"**. For example, a minute might have normal traffic and zero failed logins (so rules think it's safe), but the combination of a slight latency spike + a new country IP + a specific error code triggered the ML model.
    *   The dots in the top-right corner represent **"Both ML & Rules Flagged"** (e.g., `2026-11-18 15:12` where both scores were above 95). These are confirmed, high-severity incidents.

#### 3. Top 15 ML-Flagged Anomalous Minutes
*   **What the Data Shows:** Look at the top row: `2026-11-19 11:33` has an ML score of 100, but a Rule score of 55.2. The underlying data shows 175 total events, a 23.4% failed login rate, and a 1.2x latency spike.
*   **Interpretation:** Individually, none of these metrics are catastrophic (rules didn't trigger). But collectively, they represent a highly unusual state for that specific time, which the Isolation Forest caught.

### 💡 Business Impact
1.  **Zero-Day Attack Detection:** Rule-based systems fail against new attack types. The ML model learns the baseline of "normal" behavior, allowing it to detect novel, never-before-seen attack vectors.
2.  **Reduced Analyst Fatigue:** By using the "Consensus" method, SOC analysts can focus only on the `Both ML & Rules` flagged minutes (27 minutes at 5% sensitivity) for critical intervention, reducing alert fatigue.

---

## 🌟 Bonus: Enterprise Application Features (AI & Automation)

Beyond data visualization, the Streamlit application was built with an "Analyst-First" mindset, integrating AI and automation to save time.

### 1. 🤖 AI-Powered Q&A and Summaries (Groq API)
*   **Feature:** Users can ask natural language questions (e.g., *"Which IP looks riskiest right now?"*) in the sidebar.
*   **Engineering:** Integrated the **Groq API** (`gpt-oss-120b` model) for ultra-fast inference. 
*   **Graceful Degradation:** If the Groq API key is missing or the API fails, the application automatically falls back to a rule-based text generator, ensuring the dashboard never breaks.

### 2. 📥 Automated PPTX Report Generation
*   **Feature:** A one-click "Download PPTX Presentation" button.
*   **Engineering:** Used `python-pptx` to programmatically generate a dark-themed PowerPoint presentation. It extracts the KPIs, the AI-generated summaries for all 4 pages, and formats them into a boardroom-ready deck. This saves a security analyst hours of manual reporting time.

### 3. 🛡️ Data Resilience (Parquet Fallback)
*   **Feature:** The dashboard never goes blank.
*   **Engineering:** If the Snowflake connection fails (e.g., warehouse suspended or network error), the app seamlessly loads local `.parquet` backup files stored in the `data/secops_backup` directory and displays a warning: `Data Source: Parquet Backup (Offline)`.

### 4. 🎨 Custom Dark-Mode Command Center UI
*   **Feature:** A sleek, custom UI built with Streamlit and CSS injections.
*   **Engineering:** Overcame Streamlit's default white-theme limitations by injecting custom CSS for metric cards, chart backgrounds, and scrollbars. The palette (Black `#000000` with Cyan `#38bdf8`) mimics a professional SOC (Security Operations Center) monitor.


<img width="1897" height="910" alt="Screenshot 2026-12-02 115129" src="https://github.com/user-attachments/assets/da6dc0f3-dd28-410a-985f-dc0ab2fd78cc" />

