# Project Context & Build Log: YouTube Monetization & Ad-Fraud ELT Pipeline

This document summarizes the full architecture, pivots, mistakes/mishaps, fixes, and final verified results from building the **YouTube Monetization & Ad-Fraud ELT Pipeline** so it can be used as complete context for follow-up discussions.

---

## 1. Final Blueprint & Architecture

### Goal
Build an end-to-end ELT pipeline that ingests live YouTube trending video metrics and simulated ad-click telemetry, filters out invalid bot traffic, and calculates daily creator payouts and ad-fraud rates inside a Snowflake Medallion Lakehouse.

### Data Flow
```text
[YouTube Data API v3] + [Faker Clickstream Generator (~12% Bot Traffic)]
                                |
                                v  (Python Extractors / Airflow Tasks)
                      [Local JSON in data/]
                                |
                                v  (Snowflake PUT via Python Connector)
         [Snowflake Internal Stage: @STAGING.RAW_STAGE]
                                |
                                v  (COPY INTO)
             [BRONZE: RAW_YOUTUBE_API, RAW_CLICKSTREAM]
                                |
          +---------------------+---------------------+
          v                                           v
[SILVER: CLEAN_YOUTUBE_METRICS & CLEAN_AD_CLICKS]  [SILVER: FRAUD_QUARANTINE]
          |                                           |
          +---------------------+---------------------+
                                v
      [GOLD: DAILY_CREATOR_PAYOUTS & AD_CAMPAIGN_PERFORMANCE]
```

### Tech Stack
* **Language:** Python 3.11 (`.venv`)
* **APIs & Data Gen:** `google-api-python-client` (YouTube Data API v3), `faker`, `python-dotenv`, `pydantic`
* **Cloud Data Warehouse:** Snowflake (`snowflake-connector-python`), Internal Stage (`@STAGING.RAW_STAGE`), `VARIANT` JSON, `COPY INTO`, `MERGE INTO`, `QUALIFY ROW_NUMBER()`
* **Orchestration:**
  * **Local runner:** `pipeline_runner.py` (lightweight, zero Docker RAM overhead)
  * **Containerized scheduler:** Dockerized Apache Airflow 2.9.0 (`docker-compose.yaml` + `dags/youtube_elt_dag.py`)
* **Repository:** `https://github.com/izmarcoe/YouTube-Monetization-Ad-Fraud-ELT-Pipeline.git` (`main`)

---

## 2. Major Architecture Pivots

1. **Databricks -> Snowflake:**
   * Originally planned with Databricks (PySpark + Delta Lake).
   * Switched to **Snowflake** using `VARIANT` columns for schema-on-read JSON, `MERGE INTO` for upserts, and `QUALIFY` for deduplication.
2. **AWS S3 + IAM -> Snowflake Internal Named Stage:**
   * Originally planned to land raw JSON in AWS S3 using `boto3` and load into Snowflake via Storage Integration.
   * Dropped AWS completely to avoid attaching a credit card. Replaced S3 with **Snowflake Internal Stage** (`@YOUTUBE_LAKEHOUSE_DB.STAGING.RAW_STAGE`) and `PUT file://...` uploads.
3. **Docker-First -> Local-First -> Docker Airflow at the End:**
   * Docker Desktop + WSL 2 + Airflow containers consumed too much RAM during active development/multitasking.
   * Paused Docker, built and verified all extractors, SQL layers, and `pipeline_runner.py` locally in `.venv`, then added `dags/youtube_elt_dag.py` and brought Dockerized Airflow back up at the end to verify scheduled orchestration.

---

## 3. Mistakes, Mishaps, and How They Were Fixed

1. **Assumed Docker was already installed:**
   * Docker Desktop was not installed on Windows initially.
   * **Fix:** Installed WSL 2 + Docker Desktop and verified with `docker run hello-world`.
2. **Snowsight UI Navigation ("Projects" vs. "Workspaces"):**
   * Newer Snowsight UI moved Worksheets under **Workspaces -> SQL file** instead of "Projects".
3. **Snowflake Login Error `390100 (Incorrect username or password)`:**
   * **Cause 1:** `.env` used the Google login email instead of `SELECT CURRENT_USER()` (`marcobarraquio091504`).
   * **Cause 2:** `ALTER USER marcobarraquio091504` failed because Snowflake uppercases unquoted identifiers while the username was lowercase (`"marcobarraquio091504"`).
   * **Cause 3:** Accounts created via Google SSO have password/SSO restrictions for programmatic Python logins.
   * **Fix:** Created a dedicated service user `AIRFLOW_USER` with `MUST_CHANGE_PASSWORD = FALSE` and `GRANT ROLE ACCOUNTADMIN TO USER AIRFLOW_USER;`.
4. **Warehouse `COMPUTE_WH` Missing on First Trial Account:**
   * The first Snowflake trial account only had `SNOWFLAKE_LEARNING_WH` pre-configured.
   * **Fix:** Switched `.env` and SQL to `SNOWFLAKE_LEARNING_WH` on that account (later used `COMPUTE_WH` on the second trial account).
5. **Running Single Line vs. Full Script in Snowsight:**
   * Clicking Run in Snowsight only executed the single statement under the cursor (causing `AIRFLOW_USER does not exist` before `CREATE USER` ran, and `RAW_YOUTUBE_API does not exist` when running `SELECT COUNT(*)` before `02_bronze.sql`).
   * **Fix:** Always select all (`Ctrl + A`) before running (`Ctrl + Enter`).
6. **First Snowflake 30-Day Trial Expired (`CMWDGGT-OK96841`):**
   * Lost Snowsight access after trial expiration; Snowflake CLI (`snow`) cannot bypass an expired account.
   * **Fix:** Created a fresh Snowflake trial account (`GZTNAVA-FS26788`), re-ran setup SQL, and updated `.env`.
   * *Minor SQL mishap on new account:* `GRANT ALL PRIVILEGES ON DATABASE ... TO USER AIRFLOW_USER` threw `Cannot grant object creation privileges to users`. Removed those `TO USER` grants because `GRANT ROLE ACCOUNTADMIN TO USER AIRFLOW_USER` already grants full access.
7. **Airflow `ModuleNotFoundError: No module named 'extractors'`:**
   * The official Airflow `docker-compose.yaml` only mounts `dags/`, `logs/`, `config/`, and `plugins/` into `/opt/airflow/`.
   * **Fix:** Added volume mounts for `./extractors`, `./snowflake`, `./data`, and `./.env` in `docker-compose.yaml`, plus `sys.path.insert(0, "/opt/airflow")` at the top of `dags/youtube_elt_dag.py`.
8. **Airflow `localhost:8080` `ERR_EMPTY_RESPONSE`:**
   * Webserver needed ~20-40 seconds to boot after `docker compose up -d`. Resolved by waiting and refreshing.
9. **`.gitignore` Missing Local Folders:**
   * Updated `.gitignore` to ignore `.venv/`, `data/`, `logs/`, and `__pycache__/` before committing and pushing to GitHub.

---

## 4. Implemented Files & Verified Results

### Project Structure
* `extractors/youtube_extractor.py` — Fetches top 50 trending US videos (`snippet,statistics,contentDetails`) from YouTube Data API v3 into `data/youtube_raw_<timestamp>.json`.
* `extractors/clickstream_generator.py` — Generates 500 synthetic ad events (`impression`, `ad_click`, `skip`) linked to real extracted `video_id`s, injecting ~12% bot anomalies.
* `extractors/stage_uploader.py` — Runs Snowflake `PUT` with `AUTO_COMPRESS=TRUE OVERWRITE=TRUE` into `@YOUTUBE_LAKEHOUSE_DB.STAGING.RAW_STAGE`.
* `snowflake/02_bronze.sql` — Creates `BRONZE.RAW_YOUTUBE_API` and `BRONZE.RAW_CLICKSTREAM` (`VARIANT` + metadata columns) and runs `COPY INTO`.
* `snowflake/03_silver.sql` — Flattens JSON, deduplicates with `QUALIFY ROW_NUMBER()`, `MERGE INTO` `SILVER.CLEAN_YOUTUBE_METRICS` and `SILVER.CLEAN_AD_CLICKS`, and routes bot traffic to `SILVER.FRAUD_QUARANTINE`.
* `snowflake/04_gold.sql` — Builds `GOLD.DAILY_CREATOR_PAYOUTS` ($3.50 baseline RPM, Engagement Rate %) and `GOLD.AD_CAMPAIGN_PERFORMANCE` (Fraud Rate %, verified vs. blocked ad spend).
* `pipeline_runner.py` — Local Python orchestrator executing extraction, staging, and Medallion SQL end-to-end.
* `dags/youtube_elt_dag.py` — Airflow DAG (`youtube_monetization_elt`, `@daily`, 6 tasks: `[extract_youtube_trending, generate_clickstream] >> upload_to_snowflake_stage >> load_bronze >> transform_silver >> aggregate_gold`).
* `README.md` — Portfolio-ready documentation with Shields.io badges, plain-English overview, architecture diagram, and both local and Docker Airflow run instructions.

### Verified Run Outputs
* **YouTube Extraction:** `47` videos saved to `data/youtube_raw_20261207_084335.json`.
* **Clickstream Generation:** `500` events saved to `data/clickstream_20261207_084437.json`.
* **Stage Upload:** Both files `UPLOADED` to `@YOUTUBE_LAKEHOUSE_DB.STAGING.RAW_STAGE`.
* **Bronze Load:** `500` clickstream rows parsed/loaded with `0` errors.
* **Silver Filtering & Quarantine:**
  * `439` clean ad-click events merged into `SILVER.CLEAN_AD_CLICKS`.
  * `61` bot events quarantined in `SILVER.FRAUD_QUARANTINE`:
    * `WATCH_TIME_OVERFLOW`: 19
    * `FAST_CLICK_BOT`: 17
    * `IP_FLOOD`: 15
    * `BOT_USER_AGENT`: 10
* **Gold Tables:** `GOLD.DAILY_CREATOR_PAYOUTS` and `GOLD.AD_CAMPAIGN_PERFORMANCE` populated and verified in Snowsight.
* **Airflow DAG Run:** All 6 tasks in `youtube_monetization_elt` completed with `success` in 27 seconds.
