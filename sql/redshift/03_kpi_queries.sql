-- =====================================================================
-- Redshift: business KPIs on the star schema (also used by the QuickSight dashboard)
-- Note: percentages are calculated as 100.0 * defaults / loans in DOUBLE PRECISION.
--       AVG() on a 1.0/0 CASE keeps only one decimal in Redshift (0.13 -> 0.1 -> 10%).
-- =====================================================================

-- 1. Loan default rate by region
SELECT d.region, COUNT(*) AS loans,
       CAST(100.0 * SUM(CASE WHEN f.is_default THEN 1 ELSE 0 END)::DOUBLE PRECISION / COUNT(*) AS DECIMAL(5,1)) AS default_rate_pct
FROM gold.fact_loans f
JOIN gold.dim_district d ON f.district_id = d.district_id
GROUP BY d.region
ORDER BY default_rate_pct DESC;

-- 2. Money in vs money out per year
SELECT dd.year,
       ROUND(SUM(CASE WHEN f.signed_amount > 0 THEN f.signed_amount ELSE 0 END)) AS money_in,
       ROUND(SUM(CASE WHEN f.signed_amount < 0 THEN -f.signed_amount ELSE 0 END)) AS money_out
FROM gold.fact_transactions f
JOIN gold.dim_date dd ON f.date_key = dd.date_key
GROUP BY dd.year
ORDER BY dd.year;

-- 3. Card types by customer age band
SELECT c.age_band, k.card_type, COUNT(*) AS cards
FROM gold.dim_card k
JOIN gold.dim_customer c ON k.client_id = c.client_id
GROUP BY c.age_band, k.card_type
ORDER BY c.age_band, k.card_type;

-- 4. Weekday vs weekend transactions
SELECT dd.is_weekend, COUNT(*) AS transactions, ROUND(AVG(f.amount), 2) AS avg_amount
FROM gold.fact_transactions f
JOIN gold.dim_date dd ON f.date_key = dd.date_key
GROUP BY dd.is_weekend;

-- 5. Default rate by gender and age band
SELECT c.gender, c.age_band, COUNT(*) AS loans,
       CAST(100.0 * SUM(CASE WHEN f.is_default THEN 1 ELSE 0 END)::DOUBLE PRECISION / COUNT(*) AS DECIMAL(5,1)) AS default_rate_pct
FROM gold.fact_loans f
JOIN gold.dim_customer c ON f.client_id = c.client_id
GROUP BY c.gender, c.age_band
ORDER BY c.gender, c.age_band;
