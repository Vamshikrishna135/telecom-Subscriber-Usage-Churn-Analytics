-- Telecom Subscriber Usage & Churn Analytics
-- Databricks SQL starter queries
-- These queries use the Gold table names from the project documentation.
-- Run DESCRIBE first and adjust column names in later queries to match your tables.

-- 1. Inspect the Gold table structures
DESCRIBE TABLE gold_churn_summary;
DESCRIBE TABLE gold_usage_summary;
DESCRIBE TABLE gold_ticket_summary;
DESCRIBE TABLE gold_churn_drivers;

-- 2. Preview Gold tables
SELECT * FROM gold_churn_summary LIMIT 100;
SELECT * FROM gold_usage_summary LIMIT 100;
SELECT * FROM gold_ticket_summary LIMIT 100;
SELECT * FROM gold_churn_drivers LIMIT 100;

-- 3. Check row counts in each Gold table
SELECT 'gold_churn_summary' AS table_name, COUNT(*) AS row_count
FROM gold_churn_summary
UNION ALL
SELECT 'gold_usage_summary', COUNT(*)
FROM gold_usage_summary
UNION ALL
SELECT 'gold_ticket_summary', COUNT(*)
FROM gold_ticket_summary
UNION ALL
SELECT 'gold_churn_drivers', COUNT(*)
FROM gold_churn_drivers;

-- 4. Check for NULL values in the key Gold tables.
-- Replace <column_name> with actual column names after running DESCRIBE.
-- Example:
-- SELECT COUNT(*) AS null_rows
-- FROM gold_churn_summary
-- WHERE <column_name> IS NULL;

-- 5. Example analytical query templates.
-- Uncomment and replace column names to match the actual Gold table schema.

-- Churn summary by region:
-- SELECT region, SUM(churned_subscribers) AS churned_subscribers,
--        SUM(total_subscribers) AS total_subscribers,
--        ROUND(100.0 * SUM(churned_subscribers) / NULLIF(SUM(total_subscribers), 0), 2) AS churn_rate_pct
-- FROM gold_churn_summary
-- GROUP BY region
-- ORDER BY churn_rate_pct DESC;

-- Usage and revenue by month:
-- SELECT month, SUM(data_usage_gb) AS total_data_usage_gb,
--        SUM(revenue) AS total_revenue
-- FROM gold_usage_summary
-- GROUP BY month
-- ORDER BY month;

-- Support ticket summary by category:
-- SELECT ticket_category, COUNT(*) AS ticket_count
-- FROM gold_ticket_summary
-- GROUP BY ticket_category
-- ORDER BY ticket_count DESC;

-- Churn drivers:
-- SELECT * FROM gold_churn_drivers
-- ORDER BY churn_rate DESC;

-- Notes:
-- The column names in the commented templates are examples only.
-- Confirm actual column names with DESCRIBE before running those templates.
-- These queries are intended for Databricks SQL.
