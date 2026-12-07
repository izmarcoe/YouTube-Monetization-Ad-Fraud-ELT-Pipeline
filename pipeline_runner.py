import os
from dotenv import load_dotenv
import snowflake.connector

from extractors.youtube_extractor import extract_youtube_trending
from extractors.clickstream_generator import generate_clickstream
from extractors.stage_uploader import upload_to_stage, get_snowflake_connection


def run_sql_file(conn, filepath):
    print(f"Running {filepath}...")
    with open(filepath, "r", encoding="utf-8") as f:
        sql_text = f.read()

    # Execute each statement in the SQL file
    for cur in conn.execute_string(sql_text):
        cur.fetchall()
    print(f"Completed {filepath}")


def run_pipeline():
    load_dotenv()
    print("=== Stage 1: Extracting YouTube Trending Data ===")
    extract_youtube_trending()

    print("=== Stage 2: Generating Clickstream & Fraud Telemetry ===")
    generate_clickstream(num_events=500)

    print("=== Stage 3: Uploading Raw JSON to Snowflake Stage ===")
    upload_to_stage()

    print("=== Stage 4: Running Snowflake Medallion SQL (Bronze -> Silver -> Gold) ===")
    conn = get_snowflake_connection()
    try:
        for sql_file in [
            "snowflake/02_bronze.sql",
            "snowflake/03_silver.sql",
            "snowflake/04_gold.sql",
        ]:
            run_sql_file(conn, sql_file)
    finally:
        conn.close()

    print("=== Pipeline Complete! ===")


if __name__ == "__main__":
    run_pipeline()