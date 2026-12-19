-- =====================================================================
-- Redshift: load the gold layer from S3 with COPY (fast, parallel bulk load)
-- IAM_ROLE default = priyanka-bank-redshift-role (created by Terraform, read-only on gold/)
-- TRUNCATE first -> running this script again never creates duplicates (idempotent)
-- =====================================================================
TRUNCATE gold.dim_date;          COPY gold.dim_date          FROM 's3://bank-analytics-priyanka/gold/dim_date/'          IAM_ROLE default FORMAT AS PARQUET;
TRUNCATE gold.dim_district;      COPY gold.dim_district      FROM 's3://bank-analytics-priyanka/gold/dim_district/'      IAM_ROLE default FORMAT AS PARQUET;
TRUNCATE gold.dim_customer;      COPY gold.dim_customer      FROM 's3://bank-analytics-priyanka/gold/dim_customer/'      IAM_ROLE default FORMAT AS PARQUET;
TRUNCATE gold.dim_account;       COPY gold.dim_account       FROM 's3://bank-analytics-priyanka/gold/dim_account/'       IAM_ROLE default FORMAT AS PARQUET;
TRUNCATE gold.dim_card;          COPY gold.dim_card          FROM 's3://bank-analytics-priyanka/gold/dim_card/'          IAM_ROLE default FORMAT AS PARQUET;
TRUNCATE gold.fact_loans;        COPY gold.fact_loans        FROM 's3://bank-analytics-priyanka/gold/fact_loans/'        IAM_ROLE default FORMAT AS PARQUET;
TRUNCATE gold.fact_transactions; COPY gold.fact_transactions FROM 's3://bank-analytics-priyanka/gold/fact_transactions/' IAM_ROLE default FORMAT AS PARQUET;

-- ---------------- check: row counts must match the gold job audit ----------------
SELECT 'dim_date' AS table_name, COUNT(*) AS rows FROM gold.dim_date
UNION ALL SELECT 'dim_district',      COUNT(*) FROM gold.dim_district
UNION ALL SELECT 'dim_customer',      COUNT(*) FROM gold.dim_customer
UNION ALL SELECT 'dim_account',       COUNT(*) FROM gold.dim_account
UNION ALL SELECT 'dim_card',          COUNT(*) FROM gold.dim_card
UNION ALL SELECT 'fact_loans',        COUNT(*) FROM gold.fact_loans
UNION ALL SELECT 'fact_transactions', COUNT(*) FROM gold.fact_transactions
ORDER BY table_name;
