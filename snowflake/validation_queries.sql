-- Handy queries to check the pipeline in a Snowflake worksheet.
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;
USE DATABASE CFPB_DB;

-- 1. Load history (one row per monthly window)
SELECT * FROM RAW.LOAD_AUDIT ORDER BY loaded_at DESC;

-- 2. Raw table: size, date range, duplicates (dupes should be 0)
SELECT COUNT(*) AS rows_, COUNT(DISTINCT complaint_id) AS distinct_ids,
       COUNT(*) - COUNT(DISTINCT complaint_id) AS dupes,
       MIN(LEFT(date_received, 10)) AS min_date, MAX(LEFT(date_received, 10)) AS max_date
FROM RAW.RAW_COMPLAINTS;

-- 3. Monthly volume in raw
SELECT LEFT(date_received, 7) AS month, COUNT(*) AS complaints
FROM RAW.RAW_COMPLAINTS GROUP BY 1 ORDER BY 1;

-- 4. dbt outputs
SELECT COUNT(*) FROM ANALYTICS.FCT_COMPLAINTS;
SELECT * FROM ANALYTICS.DIM_PRODUCTS ORDER BY product_group, product;
SELECT product_group, SUM(complaints) AS complaints
FROM ANALYTICS.MART_COMPANY_PERFORMANCE GROUP BY 1 ORDER BY 2 DESC;

-- 5. Top companies excluding credit reporting
SELECT company_name, SUM(complaints) AS complaints,
       SUM(complete_timely_complaints) / NULLIF(SUM(complete_complaints), 0) AS timely_rate
FROM ANALYTICS.MART_COMPANY_PERFORMANCE
WHERE NOT is_credit_reporting
GROUP BY 1 ORDER BY 2 DESC LIMIT 15;

-- 6. Complaints per 100k residents by state
SELECT state_code, SUM(complaints) AS complaints,
       ROUND(SUM(complaints) / ANY_VALUE(population) * 100000, 1) AS per_100k
FROM ANALYTICS.MART_STATE_MONTHLY GROUP BY 1 ORDER BY per_100k DESC;
