{{
  config(
    materialized='table',
    schema='SILVER'
  )
}}

SELECT
    "id",
    "job_id",
    TRIM("agency") AS agency,
    TRIM("business_title") AS business_title,
    CASE 
        WHEN UPPER(TRIM("salary_frequency")) = 'HOURLY' THEN CAST(REPLACE("salary_range_from", ',', '') AS FLOAT) * 2080
        WHEN UPPER(TRIM("salary_frequency")) = 'DAILY' THEN CAST(REPLACE("salary_range_from", ',', '') AS FLOAT) * 260
        ELSE CAST(REPLACE("salary_range_from", ',', '') AS FLOAT)
    END AS salary_range_from,
    CASE 
        WHEN UPPER(TRIM("salary_frequency")) = 'HOURLY' THEN CAST(REPLACE("salary_range_to", ',', '') AS FLOAT) * 2080
        WHEN UPPER(TRIM("salary_frequency")) = 'DAILY' THEN CAST(REPLACE("salary_range_to", ',', '') AS FLOAT) * 260
        ELSE CAST(REPLACE("salary_range_to", ',', '') AS FLOAT)
    END AS salary_range_to,
    'ANNUAL' AS salary_frequency,
    TRY_CAST("posting_date" AS DATE) AS posting_date,
    CASE 
        WHEN "post_until" IS NULL THEN CURRENT_DATE()
        WHEN TRIM("post_until") = '' OR TRY_CAST("post_until" AS DATE) IS NULL THEN DATEADD('DAY', 30, TRY_CAST("posting_date" AS DATE))
        ELSE TRY_CAST("post_until" AS DATE)
    END AS post_until,
    DATEDIFF(
        'day',
        TRY_CAST("posting_date" AS DATE),
        CASE 
            WHEN "post_until" IS NULL THEN CURRENT_DATE()
            WHEN TRIM("post_until") = '' OR TRY_CAST("post_until" AS DATE) IS NULL THEN DATEADD('DAY', 30, TRY_CAST("posting_date" AS DATE))
            ELSE TRY_CAST("post_until" AS DATE)
        END
    ) AS posting_duration
FROM NYC_PROJECT4_DB.BRONZE.NYC_JOBS_BRONZE
WHERE EXTRACT(YEAR FROM TRY_CAST("posting_date" AS DATE)) IN (2024, 2025)
    AND "business_title" IS NOT NULL
ORDER BY "posting_date" DESC
