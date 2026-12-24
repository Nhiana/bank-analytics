-- =====================================================================
-- Customer marts from EMR Serverless. Run once as admin BEFORE enable_bigdata = true.
-- =====================================================================
CREATE TABLE IF NOT EXISTS gold_v2.mart_customer_monthly (
    client_id INTEGER, month_start DATE, transactions INTEGER, money_in DOUBLE PRECISION, money_out DOUBLE PRECISION,
    avg_money_out_3m DOUBLE PRECISION, money_out_change_pct DOUBLE PRECISION
) DISTKEY (client_id) SORTKEY (month_start);

CREATE TABLE IF NOT EXISTS gold_v2.mart_customer_segment (
    client_id INTEGER, gender VARCHAR(10), age_band VARCHAR(10), district_name VARCHAR(50), region VARCHAR(50),
    frequency INTEGER, monetary DOUBLE PRECISION, f_score INTEGER, m_score INTEGER, segment VARCHAR(40)
) DISTSTYLE ALL;

GRANT SELECT ON gold_v2.mart_customer_monthly, gold_v2.mart_customer_segment TO priyanka_bank_powerbi;
GRANT SELECT ON gold_v2.mart_customer_monthly, gold_v2.mart_customer_segment TO "IAMR:priyanka-bank-v2-api-role";

-- After the pipeline ran with EMR: how many customers are in each segment, and what are they worth?
SELECT segment, COUNT(*) AS customers, ROUND(AVG(monetary)) AS avg_money_in_czk
FROM gold_v2.mart_customer_segment GROUP BY segment ORDER BY avg_money_in_czk DESC;
