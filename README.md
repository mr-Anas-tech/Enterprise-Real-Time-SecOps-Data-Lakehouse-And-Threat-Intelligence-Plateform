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

