-- Day 1 - Step 2: "Core banking" source database (OLTP) in PostgreSQL
-- Run in pgAdmin on a database called  bank_source
-- These 5 tables play the role of the bank's operational system.
-- card.csv, order.csv and trans files stay as FILES (file-based sources).

DROP SCHEMA IF EXISTS core_banking CASCADE;
CREATE SCHEMA core_banking;
SET search_path TO core_banking;

CREATE TABLE district (
    district_id          INTEGER PRIMARY KEY,   -- A1
    district_name        VARCHAR(50),           -- A2
    region               VARCHAR(50),           -- A3
    inhabitants          INTEGER,               -- A4
    munic_lt_500         INTEGER,               -- A5  municipalities < 499 inhabitants
    munic_500_1999       INTEGER,               -- A6
    munic_2000_9999      INTEGER,               -- A7
    munic_gt_10000       INTEGER,               -- A8
    num_cities           INTEGER,               -- A9
    urban_ratio          NUMERIC(5,1),          -- A10
    avg_salary           INTEGER,               -- A11
    unemployment_95      NUMERIC(5,2),          -- A12 (has a missing value '?')
    unemployment_96      NUMERIC(5,2),          -- A13
    entrepreneurs_per_1000 INTEGER,             -- A14
    crimes_95            INTEGER,               -- A15 (has a missing value '?')
    crimes_96            INTEGER                -- A16
);

CREATE TABLE client (
    client_id     INTEGER PRIMARY KEY,
    birth_number  VARCHAR(6) NOT NULL,          -- YYMMDD, women have +50 on month (PII!)
    district_id   INTEGER REFERENCES district(district_id)
);

CREATE TABLE account (
    account_id    INTEGER PRIMARY KEY,
    district_id   INTEGER REFERENCES district(district_id),
    frequency     VARCHAR(30),                  -- statement frequency (Czech codes)
    date          INTEGER                       -- YYMMDD, account opened
);

CREATE TABLE disp (
    disp_id       INTEGER PRIMARY KEY,
    client_id     INTEGER REFERENCES client(client_id),
    account_id    INTEGER REFERENCES account(account_id),
    type          VARCHAR(10)                   -- OWNER / DISPONENT
);

CREATE TABLE loan (
    loan_id       INTEGER PRIMARY KEY,
    account_id    INTEGER REFERENCES account(account_id),
    date          INTEGER,                      -- YYMMDD
    amount        INTEGER,
    duration      INTEGER,                      -- months
    payments      NUMERIC(10,2),                -- monthly payment
    status        CHAR(1)                       -- A,B,C,D
);
