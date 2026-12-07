USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE YOUTUBE_LAKEHOUSE_DB;

-- 1. Gold Daily Creator Payouts (Baseline RPM = $3.50)
CREATE OR REPLACE TABLE GOLD.DAILY_CREATOR_PAYOUTS AS
SELECT
    CURRENT_DATE() AS report_date,
    channel_id,
    channel_title,
    category_id,
    COUNT(DISTINCT video_id) AS total_videos,
    SUM(view_count) AS verified_views,
    SUM(like_count) AS total_likes,
    SUM(comment_count) AS total_comments,
    ROUND(((SUM(like_count) + SUM(comment_count)) / NULLIF(SUM(view_count), 0)) * 100, 2) AS engagement_rate_pct,
    ROUND((SUM(view_count) / 1000.0) * 3.50, 2) AS estimated_payout_usd
FROM SILVER.CLEAN_YOUTUBE_METRICS
GROUP BY channel_id, channel_title, category_id;

-- 2. Gold Ad Campaign Performance & Fraud Rate
CREATE OR REPLACE TABLE GOLD.AD_CAMPAIGN_PERFORMANCE AS
WITH clean_agg AS (
    SELECT
        video_id,
        COUNT(*) AS verified_events,
        SUM(ad_cost_usd) AS verified_ad_spend_usd
    FROM SILVER.CLEAN_AD_CLICKS
    GROUP BY video_id
),
fraud_agg AS (
    SELECT
        video_id,
        COUNT(*) AS quarantined_bot_events,
        SUM(ad_cost_usd) AS blocked_fraud_spend_usd
    FROM SILVER.FRAUD_QUARANTINE
    GROUP BY video_id
)
SELECT
    COALESCE(c.video_id, f.video_id) AS video_id,
    COALESCE(c.verified_events, 0) AS verified_events,
    COALESCE(f.quarantined_bot_events, 0) AS quarantined_bot_events,
    COALESCE(c.verified_events, 0) + COALESCE(f.quarantined_bot_events, 0) AS total_events,
    ROUND(
        (COALESCE(f.quarantined_bot_events, 0) / NULLIF(COALESCE(c.verified_events, 0) + COALESCE(f.quarantined_bot_events, 0), 0)) * 100,
        2
    ) AS fraud_rate_pct,
    ROUND(COALESCE(c.verified_ad_spend_usd, 0), 2) AS verified_ad_spend_usd,
    ROUND(COALESCE(f.blocked_fraud_spend_usd, 0), 2) AS blocked_fraud_spend_usd
FROM clean_agg c
FULL OUTER JOIN fraud_agg f
    ON c.video_id = f.video_id;