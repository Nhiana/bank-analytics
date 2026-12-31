"""The six queries behind the QuickSight dashboard. Athena runs them on the S3 gold layer (and the Firehose archive)."""

GOLD, STREAM = "priyanka_bank_gold_v2", "priyanka_bank_stream_v2"
AGE = "CASE WHEN c.age_band = 'Under 18' THEN '0-17' ELSE c.age_band END AS age_band"      # sorts correctly
GENDER = "CASE WHEN c.gender = 'F' THEN 'Women' ELSE 'Men' END AS gender"

# name -> (SQL, {column in SQL: (QuickSight type, name shown on the dashboard)})
QUERIES = {
    # one row per month and day type
    "monthly": (f"""
SELECT CAST(date_trunc('month', d.full_date) AS date) AS month_start,
       CASE WHEN d.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
       COUNT(*) AS transactions,
       SUM(CASE WHEN f.signed_amount > 0 THEN f.signed_amount ELSE 0 END) AS money_in,
       SUM(CASE WHEN f.signed_amount < 0 THEN -f.signed_amount ELSE 0 END) AS money_out
FROM {GOLD}.fact_transactions f
JOIN {GOLD}.dim_date d ON f.date_key = d.date_key
GROUP BY 1, 2""", {
        "month_start": ("DATETIME", "Month"), "day_type": ("STRING", "Day type"),
        "transactions": ("INTEGER", "Transactions"), "money_in": ("DECIMAL", "Money in"),
        "money_out": ("DECIMAL", "Money out")}),

    # one row per loan, with the customer and district that were valid on the day of the loan
    "loans": (f"""
SELECT f.loan_id, d.full_date AS loan_date, s.region, {GENDER}, {AGE}, f.status_text, f.amount,
       CASE WHEN f.is_default THEN 1 ELSE 0 END AS is_default,
       CASE WHEN f.is_default THEN f.amount ELSE 0 END AS amount_at_risk
FROM {GOLD}.fact_loans f
JOIN {GOLD}.dim_date d ON f.date_key = d.date_key
JOIN {GOLD}.dim_customer c ON f.customer_key = c.customer_key
JOIN {GOLD}.dim_district s ON f.district_key = s.district_key""", {
        "loan_id": ("INTEGER", "Loan"), "loan_date": ("DATETIME", "Loan date"), "region": ("STRING", "Region"),
        "gender": ("STRING", "Gender"), "age_band": ("STRING", "Age band"), "status_text": ("STRING", "Loan status"),
        "amount": ("DECIMAL", "Loan amount"), "is_default": ("INTEGER", "Default rate"),
        "amount_at_risk": ("DECIMAL", "Amount at risk")}),

    # one row per customer (current version only), with the newest balance of the accounts they own
    "customers": (f"""
WITH newest AS (
    SELECT c.client_id, a.account_id, f.balance,
           ROW_NUMBER() OVER (PARTITION BY a.account_id ORDER BY f.date_key DESC, f.trans_id DESC) AS rn
    FROM {GOLD}.fact_transactions f
    JOIN {GOLD}.dim_customer c ON f.customer_key = c.customer_key
    JOIN {GOLD}.dim_account a ON f.account_key = a.account_key
), balances AS (
    SELECT client_id, SUM(balance) AS balance FROM newest WHERE rn = 1 GROUP BY client_id
), versions AS (
    SELECT client_id, COUNT(*) AS n FROM {GOLD}.dim_customer GROUP BY client_id
)
SELECT c.client_id, CONCAT('Customer ', CAST(c.client_id AS varchar)) AS customer, {GENDER}, {AGE}, c.region,
       b.balance, v.n AS versions
FROM {GOLD}.dim_customer c
JOIN versions v ON c.client_id = v.client_id
LEFT JOIN balances b ON c.client_id = b.client_id
WHERE c.is_current AND c.customer_key <> -1""", {
        "client_id": ("INTEGER", "Customer number"), "customer": ("STRING", "Customer"),
        "gender": ("STRING", "Gender"), "age_band": ("STRING", "Age band"), "region": ("STRING", "Region"),
        "balance": ("DECIMAL", "Latest balance"), "versions": ("INTEGER", "Versions")}),

    # one row per card
    "cards": (f"""
SELECT f.card_id, f.card_type, {GENDER}, {AGE}, c.region
FROM {GOLD}.fact_cards_issued f
JOIN {GOLD}.dim_customer c ON f.customer_key = c.customer_key""", {
        "card_id": ("INTEGER", "Card"), "card_type": ("STRING", "Card type"), "gender": ("STRING", "Gender"),
        "age_band": ("STRING", "Age band"), "region": ("STRING", "Region")}),

    # SCD type 2: every version of the customers who moved
    "history": (f"""
SELECT * FROM (
    SELECT client_id, ROW_NUMBER() OVER (PARTITION BY client_id ORDER BY valid_from) AS version_no,
           COUNT(*) OVER (PARTITION BY client_id) AS versions, customer_key, district_name, region, valid_from, valid_to,
           CASE WHEN is_current THEN 'Yes' ELSE 'No' END AS is_current
    FROM {GOLD}.dim_customer WHERE customer_key <> -1
) h WHERE versions > 1""", {
        "client_id": ("INTEGER", "Customer number"), "version_no": ("INTEGER", "Version"),
        "versions": ("INTEGER", "Versions"), "customer_key": ("INTEGER", "Surrogate key"),
        "district_name": ("STRING", "District"), "region": ("STRING", "Region"), "valid_from": ("DATETIME", "Valid from"),
        "valid_to": ("DATETIME", "Valid to"), "is_current": ("STRING", "Current")}),

    # the alert rules of the Lambda, applied to the raw events that Firehose archived
    "alerts": (f"""
WITH t AS (
    SELECT DISTINCT CAST(trans_id AS bigint) AS trans_id, CAST(account_id AS bigint) AS account_id,
           CAST(CONCAT('19', SUBSTR("date", 1, 2), '-', SUBSTR("date", 3, 2), '-', SUBSTR("date", 5, 2)) AS date) AS alert_date,
           "type" IN ('VYDAJ', 'VYBER') AS is_withdrawal, CAST(amount AS double) AS amount, CAST(balance AS double) AS balance
    FROM {STREAM}.raw_transactions
)
SELECT 'Large withdrawal' AS rule_name, 'Medium' AS severity, account_id, alert_date, amount, balance
FROM t WHERE is_withdrawal AND amount >= 50000
UNION ALL
SELECT 'Negative balance', 'High', account_id, alert_date, amount, balance FROM t WHERE balance < 0
UNION ALL
SELECT 'Rapid withdrawals', 'High', account_id, alert_date, SUM(amount), MIN(balance)
FROM t WHERE is_withdrawal GROUP BY account_id, alert_date HAVING COUNT(*) >= 3""", {
        "rule_name": ("STRING", "Rule"), "severity": ("STRING", "Severity"), "account_id": ("INTEGER", "Account"),
        "alert_date": ("DATETIME", "Date"), "amount": ("DECIMAL", "Amount"), "balance": ("DECIMAL", "Balance")}),
}
