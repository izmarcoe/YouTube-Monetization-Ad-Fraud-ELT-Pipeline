USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE YOUTUBE_LAKEHOUSE_DB;

-- 1. Bronze YouTube API Table
CREATE TABLE IF NOT EXISTS BRONZE.RAW_YOUTUBE_API (
    raw_payload VARIANT,
    source_filename VARCHAR,
    file_row_number NUMBER,
    ingest_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 2. Bronze Clickstream Table
CREATE TABLE IF NOT EXISTS BRONZE.RAW_CLICKSTREAM (
    raw_payload VARIANT,
    source_filename VARCHAR,
    file_row_number NUMBER,
    ingest_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

-- 3. Load YouTube API JSON from Internal Stage
COPY INTO BRONZE.RAW_YOUTUBE_API (raw_payload, source_filename, file_row_number)
FROM (
    SELECT
        $1,
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @STAGING.RAW_STAGE/youtube_api/
)
FILE_FORMAT = (FORMAT_NAME = 'STAGING.JSON_FILE_FORMAT');

-- 4. Load Clickstream JSON from Internal Stage
COPY INTO BRONZE.RAW_CLICKSTREAM (raw_payload, source_filename, file_row_number)
FROM (
    SELECT
        $1,
        METADATA$FILENAME,
        METADATA$FILE_ROW_NUMBER
    FROM @STAGING.RAW_STAGE/clickstream/
)
FILE_FORMAT = (FORMAT_NAME = 'STAGING.JSON_FILE_FORMAT');