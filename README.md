# YouTube Monetization & Ad-Fraud ELT Pipeline

## 1. What This Project Does (In Plain English)

Every day, video platforms process millions of views and ad clicks. Before paying creators or charging advertisers, the platform has to answer two big questions:
1. **Which views and clicks are real humans, and which ones are bots?**
2. **How much money did each creator actually earn?**

This project is an automated data pipeline that solves both problems. It pulls real trending video data from YouTube, pairs it with simulated ad-click logs (including fake bot traffic), and sends everything to **Snowflake** (a cloud data warehouse). Inside Snowflake, the data moves through three clean-up stages until it is ready for business reporting.

---

## 2. How the Pipeline Works

```text
[YouTube Data API v3] + [Simulated Ad-Click Generator]
                         |
                         v  (1. Extract & Generate in Python)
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
| **Python 3.11** | Runs the API extraction, synthetic data generation, and pipeline orchestration. |
| **YouTube Data API v3** | Fetches live trending video metadata, view counts, likes, and comments. |
| **Faker** | Generates realistic ad-impression and clickstream telemetry with injected bot anomalies. |
| **Snowflake** | Cloud data warehouse handling internal staging (`PUT`), raw `VARIANT` storage, and SQL transformations (`MERGE INTO`, `QUALIFY`). |

---

## 4. Project Structure

```text
YouTube-Monetization-Ad-Fraud-ELT-Pipeline/
├── extractors/
│   ├── youtube_extractor.py       # Pulls trending videos from YouTube API v3
│   ├── clickstream_generator.py   # Generates ad-click logs + ~12% bot traffic
│   └── stage_uploader.py          # Uploads JSON files to Snowflake Internal Stage
├── snowflake/
│   ├── 02_bronze.sql              # Loads raw JSON into Bronze VARIANT tables
│   ├── 03_silver.sql              # Flattens, deduplicates, and quarantines bots
│   └── 04_gold.sql                # Builds creator payout and fraud rate tables
├── pipeline_runner.py             # Runs the full ELT pipeline end-to-end
├── test_conn.py                   # Quick Snowflake connection check
├── requirements.txt               # Python dependencies
└── .env.example                   # Environment variable template
```

---

## 5. How to Run It

1. **Clone the repository and set up a virtual environment:**
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -r requirements.txt
   ```

2. **Configure your `.env` file:**
   Copy `.env.example` to `.env` and fill in your `YOUTUBE_API_KEY` and Snowflake credentials (`SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA`, `SNOWFLAKE_ROLE`).

3. **Verify your Snowflake connection:**
   ```powershell
   python test_conn.py
   ```

4. **Run the full pipeline:**
   ```powershell
   python pipeline_runner.py
   ```
