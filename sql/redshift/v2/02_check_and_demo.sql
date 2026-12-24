-- 1. Row counts              after full load   after incremental load
--    fact_transactions           1,032,767          1,056,320   (+23,553 real December rows)
--    dim_customer                    5,370              5,420   (+50 new versions)   incl. 1 "Unknown" row
--    dim_account                     4,501              4,541   (+40 new versions)   incl. 1 "Unknown" row
--    fact_loans                        682                682
--    fact_cards_issued                 892                892
SELECT 'fact_transactions' AS table_name, COUNT(*) AS row_count FROM gold_v2.fact_transactions
UNION ALL SELECT 'dim_customer', COUNT(*) FROM gold_v2.dim_customer
UNION ALL SELECT 'dim_account', COUNT(*) FROM gold_v2.dim_account
UNION ALL SELECT 'fact_loans', COUNT(*) FROM gold_v2.fact_loans
UNION ALL SELECT 'fact_cards_issued', COUNT(*) FROM gold_v2.fact_cards_issued
ORDER BY 1;

-- 2. SCD type 2: one customer, two versions (run after the incremental load)
SELECT customer_key, client_id, district_name, region, valid_from, valid_to, is_current
FROM gold_v2.dim_customer WHERE client_id = 1 ORDER BY valid_from;

-- 3. Why SCD2 matters: December transactions use the new district, older ones keep the old district
SELECT c.district_name, c.is_current, MIN(d.full_date) AS first_transaction, MAX(d.full_date) AS last_transaction, COUNT(*) AS transactions
FROM gold_v2.fact_transactions f
JOIN gold_v2.dim_customer c ON c.customer_key = f.customer_key
JOIN gold_v2.dim_date d ON d.date_key = f.date_key
WHERE c.client_id = 1 GROUP BY 1, 2 ORDER BY 3;

-- 4. Same business answer as v1: 11.1% of 682 loans in default
SELECT COUNT(*) AS loans, ROUND(100.0 * SUM(CASE WHEN is_default THEN 1 ELSE 0 END) / COUNT(*), 1) AS default_rate_pct
FROM gold_v2.fact_loans;
