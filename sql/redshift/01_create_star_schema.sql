-- =====================================================================
-- Redshift: gold star schema tables (run in Redshift Query Editor v2, database bank_dw)
-- Column order = order of the columns in the gold Parquet files (COPY matches by position)
--
-- DISTSTYLE ALL  : small dimension tables are copied to every compute node -> joins need no data movement
-- DISTKEY        : big fact tables are spread across nodes by account_id
-- SORTKEY        : rows stored in date order -> date filters read less data
-- =====================================================================
CREATE SCHEMA IF NOT EXISTS gold;

DROP TABLE IF EXISTS gold.fact_transactions;
DROP TABLE IF EXISTS gold.fact_loans;
DROP TABLE IF EXISTS gold.dim_date;
DROP TABLE IF EXISTS gold.dim_district;
DROP TABLE IF EXISTS gold.dim_customer;
DROP TABLE IF EXISTS gold.dim_account;
DROP TABLE IF EXISTS gold.dim_card;

-- ---------------- dimensions ----------------
CREATE TABLE gold.dim_date (
    full_date    DATE,
    date_key     INTEGER NOT NULL PRIMARY KEY,
    year         INTEGER,
    quarter      INTEGER,
    month        INTEGER,
    month_name   VARCHAR(10),
    day          INTEGER,
    day_name     VARCHAR(10),
    is_weekend   BOOLEAN
) DISTSTYLE ALL SORTKEY (date_key);

CREATE TABLE gold.dim_district (
    district_id             INTEGER NOT NULL PRIMARY KEY,
    district_name           VARCHAR(50),
    region                  VARCHAR(50),
    inhabitants             INTEGER,
    urban_ratio             DOUBLE PRECISION,
    avg_salary              INTEGER,
    unemployment_rate       DOUBLE PRECISION,
    crimes                  INTEGER,
    crimes_per_1000         DOUBLE PRECISION,
    entrepreneurs_per_1000  INTEGER
) DISTSTYLE ALL;

CREATE TABLE gold.dim_customer (
    client_id      INTEGER NOT NULL PRIMARY KEY,
    gender         VARCHAR(1),
    age            INTEGER,
    age_band       VARCHAR(10),
    birth_year     INTEGER,
    district_id    INTEGER REFERENCES gold.dim_district (district_id),
    district_name  VARCHAR(50),
    region         VARCHAR(50)
) DISTSTYLE ALL;

CREATE TABLE gold.dim_account (
    account_id           INTEGER NOT NULL PRIMARY KEY,
    owner_client_id      INTEGER REFERENCES gold.dim_customer (client_id),
    num_people           BIGINT,
    open_date            DATE,
    open_year            INTEGER,
    statement_frequency  VARCHAR(40),
    has_loan             BOOLEAN,
    has_card             BOOLEAN,
    district_id          INTEGER REFERENCES gold.dim_district (district_id),
    district_name        VARCHAR(50),
    region               VARCHAR(50)
) DISTSTYLE ALL;

CREATE TABLE gold.dim_card (
    card_id      INTEGER NOT NULL PRIMARY KEY,
    card_type    VARCHAR(10),
    issued_date  DATE,
    issued_year  INTEGER,
    account_id   INTEGER REFERENCES gold.dim_account (account_id),
    client_id    INTEGER REFERENCES gold.dim_customer (client_id),
    holder_type  VARCHAR(20)
) DISTSTYLE ALL;

-- ---------------- facts ----------------
CREATE TABLE gold.fact_transactions (
    trans_id       BIGINT NOT NULL PRIMARY KEY,
    date_key       INTEGER REFERENCES gold.dim_date (date_key),
    account_id     INTEGER REFERENCES gold.dim_account (account_id),
    client_id      INTEGER REFERENCES gold.dim_customer (client_id),
    district_id    INTEGER REFERENCES gold.dim_district (district_id),
    trans_type     VARCHAR(20),
    operation      VARCHAR(40),
    purpose        VARCHAR(30),
    amount         DOUBLE PRECISION,
    signed_amount  DOUBLE PRECISION,
    balance        DOUBLE PRECISION
) DISTKEY (account_id) SORTKEY (date_key);

CREATE TABLE gold.fact_loans (
    loan_id          INTEGER NOT NULL PRIMARY KEY,
    date_key         INTEGER REFERENCES gold.dim_date (date_key),
    account_id       INTEGER REFERENCES gold.dim_account (account_id),
    client_id        INTEGER REFERENCES gold.dim_customer (client_id),
    district_id      INTEGER REFERENCES gold.dim_district (district_id),
    amount           DOUBLE PRECISION,
    duration_months  INTEGER,
    monthly_payment  DOUBLE PRECISION,
    status           VARCHAR(1),
    status_text      VARCHAR(30),
    is_default       BOOLEAN
) DISTKEY (account_id) SORTKEY (date_key);
