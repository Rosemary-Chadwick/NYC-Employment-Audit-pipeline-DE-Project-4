{{
  config(
    materialized='table',
    schema='SILVER'
  )
}}

SELECT
    "id",
    "fiscal_year",
    TRIM("agency_name") AS agency_name,
    TRIM("title_description") AS title_description,
    CASE 
        WHEN UPPER(TRIM("pay_basis")) = 'HOURLY' THEN ROUND(CAST(REPLACE("base_salary", ',', '') AS FLOAT) * 2080)
        WHEN UPPER(TRIM("pay_basis")) = 'DAILY' THEN ROUND(CAST(REPLACE("base_salary", ',', '') AS FLOAT) * 260)
        ELSE ROUND(CAST(REPLACE("base_salary", ',', '') AS FLOAT))
    END AS base_salary_annual,
    'ANNUAL' AS pay_basis_standardized
FROM {{ source("BRONZE", "NYC_PAYROLL_BRONZE") }}
WHERE "fiscal_year" IN (2024, 2025)
    AND "base_salary" IS NOT NULL 
    AND TRIM("base_salary") != ''
    AND "base_salary" != '0'
    AND TRY_CAST(REPLACE("base_salary", ',', '') AS FLOAT) > 0
ORDER BY base_salary_annual DESC