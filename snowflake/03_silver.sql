USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE YOUTUBE_LAKEHOUSE_DB;

-- 1. Silver YouTube Metrics Table
CREATE TABLE IF NOT EXISTS SILVER.CLEAN_YOUTUBE_METRICS (
    video_id VARCHAR PRIMARY KEY,
    title VARCHAR,
    channel_id VARCHAR,
    channel_title VARCHAR,
    category_id VARCHAR,
    published_at TIMESTAMP_TZ,
    view_count NUMBER,
    like_count NUMBER,
    comment_count NUMBER,
    duration_iso VARCHAR,
    updated_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

MERGE INTO SILVER.CLEAN_YOUTUBE_METRICS AS target
USING (
    SELECT
        raw_payload:id::VARCHAR AS video_id,
        raw_payload:snippet:title::VARCHAR AS title,
        raw_payload:snippet:channelId::VARCHAR AS channel_id,
        raw_payload:snippet:channelTitle::VARCHAR AS channel_title,
        raw_payload:snippet:categoryId::VARCHAR AS category_id,
        TRY_TO_TIMESTAMP_TZ(raw_payload:snippet:publishedAt::VARCHAR) AS published_at,
        COALESCE(raw_payload:statistics:viewCount::NUMBER, 0) AS view_count,
        COALESCE(raw_payload:statistics:likeCount::NUMBER, 0) AS like_count,
        COALESCE(raw_payload:statistics:commentCount::NUMBER, 0) AS comment_count,
        raw_payload:contentDetails:duration::VARCHAR AS duration_iso
    FROM BRONZE.RAW_YOUTUBE_API
    WHERE COALESCE(raw_payload:statistics:viewCount::NUMBER, 0) > 0
      AND COALESCE(raw_payload:statistics:likeCount::NUMBER, 0) <= COALESCE(raw_payload:statistics:viewCount::NUMBER, 0)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY raw_payload:id::VARCHAR ORDER BY ingest_timestamp DESC) = 1
) AS src
ON target.video_id = src.video_id
WHEN MATCHED THEN UPDATE SET
    title = src.title,
    view_count = src.view_count,
    like_count = src.like_count,
    comment_count = src.comment_count,
    updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN INSERT (
    video_id, title, channel_id, channel_title, category_id,
    published_at, view_count, like_count, comment_count, duration_iso
) VALUES (
    src.video_id, src.title, src.channel_id, src.channel_title, src.category_id,
    src.published_at, src.view_count, src.like_count, src.comment_count, src.duration_iso
);

-- 2. Silver Fraud Quarantine Table
CREATE TABLE IF NOT EXISTS SILVER.FRAUD_QUARANTINE (
    event_id VARCHAR PRIMARY KEY,
    video_id VARCHAR,
    ip_address VARCHAR,
    user_agent VARCHAR,
    event_type VARCHAR,
    watch_time_seconds FLOAT,
    video_duration_seconds FLOAT,
    ad_cost_usd FLOAT,
    event_timestamp TIMESTAMP_TZ,
    fraud_reason VARCHAR,
    quarantined_at TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
);

MERGE INTO SILVER.FRAUD_QUARANTINE AS target
USING (
    SELECT
        raw_payload:event_id::VARCHAR AS event_id,
        raw_payload:video_id::VARCHAR AS video_id,
        raw_payload:ip_address::VARCHAR AS ip_address,
        raw_payload:user_agent::VARCHAR AS user_agent,
        raw_payload:event_type::VARCHAR AS event_type,
        raw_payload:watch_time_seconds::FLOAT AS watch_time_seconds,
        raw_payload:video_duration_seconds::FLOAT AS video_duration_seconds,
        raw_payload:ad_cost_usd::FLOAT AS ad_cost_usd,
        TRY_TO_TIMESTAMP_TZ(raw_payload:event_timestamp::VARCHAR) AS event_timestamp,
        CASE
            WHEN raw_payload:event_type::VARCHAR = 'ad_click' AND raw_payload:watch_time_seconds::FLOAT < 1.0 THEN 'FAST_CLICK_BOT'
            WHEN raw_payload:watch_time_seconds::FLOAT > raw_payload:video_duration_seconds::FLOAT * 2 THEN 'WATCH_TIME_OVERFLOW'
            WHEN raw_payload:user_agent::VARCHAR ILIKE ANY ('%HeadlessChrome%', '%Python-urllib%', '%curl%') THEN 'BOT_USER_AGENT'
            WHEN raw_payload:ip_address::VARCHAR = '198.51.100.24' THEN 'IP_FLOOD'
            ELSE NULL
        END AS fraud_reason
    FROM BRONZE.RAW_CLICKSTREAM
    QUALIFY ROW_NUMBER() OVER (PARTITION BY raw_payload:event_id::VARCHAR ORDER BY ingest_timestamp DESC) = 1
) AS src
ON target.event_id = src.event_id
WHEN NOT MATCHED AND src.fraud_reason IS NOT NULL THEN INSERT (
    event_id, video_id, ip_address, user_agent, event_type,
    watch_time_seconds, video_duration_seconds, ad_cost_usd, event_timestamp, fraud_reason
) VALUES (
    src.event_id, src.video_id, src.ip_address, src.user_agent, src.event_type,
    src.watch_time_seconds, src.video_duration_seconds, src.ad_cost_usd, src.event_timestamp, src.fraud_reason
);

-- 3. Silver Clean Ad Clicks Table
CREATE TABLE IF NOT EXISTS SILVER.CLEAN_AD_CLICKS (
    event_id VARCHAR PRIMARY KEY,
    video_id VARCHAR,
    session_id VARCHAR,
    viewer_id VARCHAR,
    ip_address VARCHAR,
    user_agent VARCHAR,
    event_type VARCHAR,
    watch_time_seconds FLOAT,
    video_duration_seconds FLOAT,
    ad_cost_usd FLOAT,
    event_timestamp TIMESTAMP_TZ
);

MERGE INTO SILVER.CLEAN_AD_CLICKS AS target
USING (
    SELECT
        raw_payload:event_id::VARCHAR AS event_id,
        raw_payload:video_id::VARCHAR AS video_id,
        raw_payload:session_id::VARCHAR AS session_id,
        raw_payload:viewer_id::VARCHAR AS viewer_id,
        raw_payload:ip_address::VARCHAR AS ip_address,
        raw_payload:user_agent::VARCHAR AS user_agent,
        raw_payload:event_type::VARCHAR AS event_type,
        raw_payload:watch_time_seconds::FLOAT AS watch_time_seconds,
        raw_payload:video_duration_seconds::FLOAT AS video_duration_seconds,
        raw_payload:ad_cost_usd::FLOAT AS ad_cost_usd,
        TRY_TO_TIMESTAMP_TZ(raw_payload:event_timestamp::VARCHAR) AS event_timestamp
    FROM BRONZE.RAW_CLICKSTREAM
    WHERE NOT (
        (raw_payload:event_type::VARCHAR = 'ad_click' AND raw_payload:watch_time_seconds::FLOAT < 1.0)
        OR (raw_payload:watch_time_seconds::FLOAT > raw_payload:video_duration_seconds::FLOAT * 2)
        OR (raw_payload:user_agent::VARCHAR ILIKE ANY ('%HeadlessChrome%', '%Python-urllib%', '%curl%'))
        OR (raw_payload:ip_address::VARCHAR = '198.51.100.24')
    )
    QUALIFY ROW_NUMBER() OVER (PARTITION BY raw_payload:event_id::VARCHAR ORDER BY ingest_timestamp DESC) = 1
) AS src
ON target.event_id = src.event_id
WHEN NOT MATCHED THEN INSERT (
    event_id, video_id, session_id, viewer_id, ip_address, user_agent,
    event_type, watch_time_seconds, video_duration_seconds, ad_cost_usd, event_timestamp
) VALUES (
    src.event_id, src.video_id, src.session_id, src.viewer_id, src.ip_address, src.user_agent,
    src.event_type, src.watch_time_seconds, src.video_duration_seconds, src.ad_cost_usd, src.event_timestamp
);