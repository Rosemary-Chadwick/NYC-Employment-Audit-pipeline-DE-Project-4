{{
  config(
    materialized='table',
    schema='SILVER'
  )
}}

SELECT
    "id",
    TRIM("Top Posted Job Titles") AS job_title,
    CAST("Unnamed: 1" AS INTEGER) AS total_postings,
    CAST("Unnamed: 2" AS INTEGER) AS unique_postings,
    CAST(REGEXP_SUBSTR("Unnamed: 3", '\\d+') AS INTEGER) AS median_posting_duration
FROM {{ source("BRONZE", "LIGHTCAST_JOB_POSTINGS_JOB_TITLES_BRONZE") }}
WHERE "Top Posted Job Titles" IS NOT NULL
    AND "Top Posted Job Titles" != 'Job Title'
    AND "Unnamed: 1" IS NOT NULL
    AND CAST("Unnamed: 1" AS INTEGER) > 0
ORDER BY total_postings DESC