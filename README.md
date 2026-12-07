# YouTube Monetization & Ad-Fraud ELT Pipeline

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat&logo=python&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Data_Cloud-29B5E8?style=flat&logo=snowflake&logoColor=white)
![Apache Airflow](https://img.shields.io/badge/Apache_Airflow-2.9.0-017CEE?style=flat&logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat&logo=docker&logoColor=white)
![YouTube API](https://img.shields.io/badge/YouTube_Data_API-v3-FF0000?style=flat&logo=youtube&logoColor=white)
![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)

An end-to-end hybrid-cloud ELT data pipeline that ingests live YouTube trending video metrics and simulated ad-click telemetry, filters out invalid bot traffic, and calculates daily creator payouts inside a Snowflake Medallion Lakehouse.

This repository supports both **lightweight local execution** (`pipeline_runner.py`) and **containerized orchestration** via **Dockerized Apache Airflow** (`docker-compose.yaml`), complete with schema-on-read JSON ingestion, automated fraud quarantine, and business-ready Gold analytics tables.

---

## 1. What This Project Does (In Plain English)

Every day, video platforms process millions of views and ad clicks. Before paying creators or charging advertisers, the platform has to answer two big questions:
1. **Which views and clicks are real humans, and which ones are bots?**
2. **How much money did each creator actually earn?**

This pipeline pulls real trending video data from YouTube, pairs it with simulated ad-click logs (including fake bot traffic), and sends everything to **Snowflake**. Inside Snowflake, the data moves through three clean-up stages until it is ready for business reporting.

---

## 2. How the Pipeline Works

```text
[YouTube Data API v3] + [Simulated Ad-Click Generator]
                         |
                         v  (1. Extract & Generate in Python / Airflow)
               [Local JSON Files]
                         |
                         v  (2. Upload via Snowflake PUT)
          [Snowflake Internal Stage]
                         |
                         v  (3. Bronze: Raw JSON Storage)
         [Snowflake: BRONZE (VARIANT)]
                         |
                         v  (4. Silver: Clean, Deduplicate & Catch Bots)
  [Snowflake: SILVER + FRAUD_QUARANTINE]
                         |
                         v  (5. Gold: Creator Payouts & Fraud Metrics)
           [Snowflake: GOLD Tables]
```

### The Three-Layer Data Cleanup (Medallion Architecture)

* **Bronze Layer (Raw Landing):**
  Everything arrives as raw, untouched JSON files and is loaded into Snowflake `VARIANT` columns using `COPY INTO`. Nothing is deleted or changed here, so there is always a full audit trail.
* **Silver Layer (Cleaning & Bot Filtering):**
  The messy nested JSON is flattened into structured tables (`CLEAN_YOUTUBE_METRICS` and `CLEAN_AD_CLICKS`), and duplicate records are removed using `QUALIFY ROW_NUMBER()`. At the same time, suspicious ad events are caught and moved to `FRAUD_QUARANTINE` based on four rules:
  * **Fast-Click Bots:** Ad clicks happening in under 1 second of watch time.
  * **Watch-Time Overflow:** Watch time reported as more than double the video's actual length.
  * **Bot User Agents:** Traffic coming from headless browsers or scripts (`HeadlessChrome`, `Python-urllib`, `curl`).
  * **IP Flooding:** Repeated rapid clicks from a known abusive IP address.
* **Gold Layer (Business Ready):**
  Clean data is summarized into two reporting tables:
  * `DAILY_CREATOR_PAYOUTS`: Calculates engagement rate (%) and estimated creator earnings using a baseline RPM of $3.50 per 1,000 views.
  * `AD_CAMPAIGN_PERFORMANCE`: Tracks verified ad spend, blocked fraud spend, and overall fraud rate (%) per video.

---

## 3. Tech Stack

| Tool | Role in the Pipeline |
| :--- | :--- |
| **Python 3.11** | Runs the API extraction, synthetic data generation, and local orchestration. |
| **Apache Airflow (Docker)** | Optional containerized scheduler for running the ELT workflow on a daily schedule. |
| **YouTube Data API v3** | Fetches live trending video metadata, view counts, likes, and comments. |
| **Faker** | Generates realistic ad-impression and clickstream telemetry with injected bot anomalies. |
| **Snowflake** | Cloud data warehouse handling internal staging (`PUT`), raw `VARIANT` storage, and SQL transformations (`MERGE INTO`, `QUALIFY`). |

---

## 4. Project Structure

```text
YouTube-Monetization-Ad-Fraud-ELT-Pipeline/
├── dags/                          # Airflow DAGs (for Dockerized scheduling)
├── extractors/
│   ├── youtube_extractor.py       # Pulls trending videos from YouTube API v3
│   ├── clickstream_generator.py   # Generates ad-click logs + ~12% bot traffic
│   └── stage_uploader.py          # Uploads JSON files to Snowflake Internal Stage
├── snowflake/
│   ├── 02_bronze.sql              # Loads raw JSON into Bronze VARIANT tables
│   ├── 03_silver.sql              # Flattens, deduplicates, and quarantines bots
│   └── 04_gold.sql                # Builds creator payout and fraud rate tables
├── docker-compose.yaml            # Local Apache Airflow + PostgreSQL stack
├── pipeline_runner.py             # Runs the full ELT pipeline end-to-end locally
├── test_conn.py                   # Quick Snowflake connection check
├── requirements.txt               # Python dependencies
└── .env.example                   # Environment variable template
```

---

## 5. How to Run It

### Option A: Lightweight Local Run (No Docker)
1. **Set up your virtual environment:**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```
2. **Configure `.env`:** Copy `.env.example` to `.env` and fill in your `YOUTUBE_API_KEY` and Snowflake credentials.
3. **Verify Snowflake connection & run the pipeline:**
   ```powershell
   python test_conn.py
   python pipeline_runner.py
   ```

### Option B: Dockerized Apache Airflow
1. **Start Docker Desktop**, then bring up Airflow:
   ```powershell
   docker compose up -d
   ```
2. Open **`http://localhost:8080`** (default login: `airflow` / `airflow`) and trigger `youtube_monetization_elt` from `dags/`.

---

## 6. Verified Execution & Results

### Local End-to-End Run (`pipeline_runner.py`)
![Local Pipeline Runner](assets/pipeline_runner.jpg)

### Dockerized Airflow Stack (`docker compose up -d`)
![Docker Airflow Containers](assets/docker_airflow_up.png)

### Airflow DAG Execution (`youtube_monetization_elt`)
![Airflow DAG Success](assets/airflow_dag_success.png)

### Snowflake fraud quarantine results

In this run, the Silver-layer rules flagged 61 of 500 simulated ad events (12.2%). The query groups the quarantined events by the rule each one triggered.

![Snowflake query results showing 19 watch-time overflows, 17 fast clicks, 15 IP flags, and 10 bot user agents](assets/snowflake_fraud_quarantine.png)
