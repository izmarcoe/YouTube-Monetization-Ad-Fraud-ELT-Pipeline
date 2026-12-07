import sys
sys.path.insert(0, "/opt/airflow")
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

from extractors.youtube_extractor import extract_youtube_trending
from extractors.clickstream_generator import generate_clickstream
from extractors.stage_uploader import upload_to_stage, get_snowflake_connection


def run_snowflake_sql(filepath: str):
    conn = get_snowflake_connection()
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            sql_text = f.read()
        for cur in conn.execute_string(sql_text):
            cur.fetchall()
    finally:
        conn.close()


default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="youtube_monetization_elt",
    default_args=default_args,
    description="Daily YouTube Monetization & Ad-Fraud ELT Pipeline",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["youtube", "snowflake", "elt"],
) as dag:

    t1_extract_youtube = PythonOperator(
        task_id="extract_youtube_trending",
        python_callable=extract_youtube_trending,
    )

    t2_generate_clickstream = PythonOperator(
        task_id="generate_clickstream",
        python_callable=generate_clickstream,
        op_kwargs={"num_events": 500},
    )

    t3_upload_stage = PythonOperator(
        task_id="upload_to_snowflake_stage",
        python_callable=upload_to_stage,
    )

    t4_bronze = PythonOperator(
        task_id="load_bronze",
        python_callable=run_snowflake_sql,
        op_kwargs={"filepath": "snowflake/02_bronze.sql"},
    )

    t5_silver = PythonOperator(
        task_id="transform_silver",
        python_callable=run_snowflake_sql,
        op_kwargs={"filepath": "snowflake/03_silver.sql"},
    )

    t6_gold = PythonOperator(
        task_id="aggregate_gold",
        python_callable=run_snowflake_sql,
        op_kwargs={"filepath": "snowflake/04_gold.sql"},
    )

    [t1_extract_youtube, t2_generate_clickstream] >> t3_upload_stage >> t4_bronze >> t5_silver >> t6_gold