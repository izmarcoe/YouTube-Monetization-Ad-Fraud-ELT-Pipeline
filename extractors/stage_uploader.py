import os
import glob
from pathlib import Path
from dotenv import load_dotenv
import snowflake.connector


def get_snowflake_connection():
    load_dotenv()
    return snowflake.connector.connect(
        account=os.getenv("SNOWFLAKE_ACCOUNT"),
        user=os.getenv("SNOWFLAKE_USER"),
        password=os.getenv("SNOWFLAKE_PASSWORD"),
        warehouse=os.getenv("SNOWFLAKE_WAREHOUSE"),
        database=os.getenv("SNOWFLAKE_DATABASE"),
        schema=os.getenv("SNOWFLAKE_SCHEMA"),
        role=os.getenv("SNOWFLAKE_ROLE"),
    )


def upload_to_stage():
    conn = get_snowflake_connection()
    cur = conn.cursor()

    try:
        targets = [
            ("data/youtube_raw_*.json", "@YOUTUBE_LAKEHOUSE_DB.STAGING.RAW_STAGE/youtube_api/"),
            ("data/clickstream_*.json", "@YOUTUBE_LAKEHOUSE_DB.STAGING.RAW_STAGE/clickstream/"),
        ]

        for pattern, stage_path in targets:
            files = sorted(glob.glob(pattern))
            if not files:
                print(f"No files found matching {pattern}")
                continue

            latest_file = Path(files[-1]).resolve().as_posix()
            put_sql = f"PUT 'file://{latest_file}' {stage_path} AUTO_COMPRESS=TRUE OVERWRITE=TRUE;"
            cur.execute(put_sql)
            result = cur.fetchall()
            print(f"Uploaded {latest_file} -> {stage_path} | Status: {result[0][6]}")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    upload_to_stage()