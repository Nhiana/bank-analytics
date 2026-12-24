-- =====================================================================
-- v2 star schema with surrogate keys and SCD type 2 (Query Editor v2, database bank_dw)
-- New schema gold_v2: the v1 schema "gold" and the v1 dashboard are not touched.
-- Column order = column order of the gold Parquet files (COPY matches by position)
-- *_key = surrogate key (our own number), *_id = natural key (the bank's number)
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS gold_v2;

CREATE TABLE IF NOT EXISTS gold_v2.dim_date (
    date_key INTEGER NOT NULL PRIMARY KEY, full_date DATE, year INTEGER, quarter INTEGER, month INTEGER,
    month_name VARCHAR(10), day INTEGER, day_name VARCHAR(10), is_weekend BOOLEAN
) DISTSTYLE ALL SORTKEY (date_key);

CREATE TABLE IF NOT EXISTS gold_v2.dim_district (
    district_key INTEGER NOT NULL PRIMARY KEY, district_id INTEGER, district_name VARCHAR(50), region VARCHAR(50),
    inhabitants INTEGER, urban_ratio DOUBLE PRECISION, avg_salary INTEGER, unemployment_rate DOUBLE PRECISION,
    crimes_per_1000 DOUBLE PRECISION,
    valid_from DATE, valid_to DATE, is_current BOOLEAN, row_hash VARCHAR(64)
) DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS gold_v2.dim_customer (
    customer_key INTEGER NOT NULL PRIMARY KEY, client_id INTEGER, gender VARCHAR(10), age INTEGER, age_band VARCHAR(10),
    birth_year INTEGER, district_id INTEGER, district_name VARCHAR(50), region VARCHAR(50),
    valid_from DATE, valid_to DATE, is_current BOOLEAN, row_hash VARCHAR(64)
) DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS gold_v2.dim_account (
    account_key INTEGER NOT NULL PRIMARY KEY, account_id INTEGER, open_date DATE, statement_frequency VARCHAR(40),
    district_id INTEGER, district_name VARCHAR(50), region VARCHAR(50),
    valid_from DATE, valid_to DATE, is_current BOOLEAN, row_hash VARCHAR(64)
) DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS gold_v2.dim_transaction_type (
    transaction_type_key INTEGER NOT NULL PRIMARY KEY, trans_type VARCHAR(40), operation VARCHAR(40), purpose VARCHAR(40)
) DISTSTYLE ALL;

CREATE TABLE IF NOT EXISTS gold_v2.fact_transactions (
    trans_id BIGINT NOT NULL PRIMARY KEY,
    date_key INTEGER REFERENCES gold_v2.dim_date (date_key),
    customer_key INTEGER REFERENCES gold_v2.dim_customer (customer_key),
    account_key INTEGER REFERENCES gold_v2.dim_account (account_key),
    district_key INTEGER REFERENCES gold_v2.dim_district (district_key),
    transaction_type_key INTEGER REFERENCES gold_v2.dim_transaction_type (transaction_type_key),
    amount DOUBLE PRECISION, signed_amount DOUBLE PRECISION, balance DOUBLE PRECISION, load_batch_date DATE
) DISTKEY (account_key) SORTKEY (date_key);

CREATE TABLE IF NOT EXISTS gold_v2.fact_loans (
    loan_id INTEGER NOT NULL PRIMARY KEY,
    date_key INTEGER REFERENCES gold_v2.dim_date (date_key),
    customer_key INTEGER REFERENCES gold_v2.dim_customer (customer_key),
    account_key INTEGER REFERENCES gold_v2.dim_account (account_key),
    district_key INTEGER REFERENCES gold_v2.dim_district (district_key),
    amount DOUBLE PRECISION, duration_months INTEGER, monthly_payment DOUBLE PRECISION,
    status VARCHAR(1), status_text VARCHAR(30), is_default BOOLEAN
) DISTKEY (account_key) SORTKEY (date_key);

CREATE TABLE IF NOT EXISTS gold_v2.fact_cards_issued (
    card_id INTEGER NOT NULL PRIMARY KEY,
    date_key INTEGER REFERENCES gold_v2.dim_date (date_key),
    customer_key INTEGER REFERENCES gold_v2.dim_customer (customer_key),
    account_key INTEGER REFERENCES gold_v2.dim_account (account_key),
    district_key INTEGER REFERENCES gold_v2.dim_district (district_key),
    card_type VARCHAR(10), holder_type VARCHAR(20), cards_issued INTEGER
) DISTKEY (account_key) SORTKEY (date_key);
