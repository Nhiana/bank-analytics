-- =====================================================================
-- Redshift: read-only login for the Power BI dashboard (least privilege)
-- Run once in Query Editor v2 as the admin user.
-- Set your own password when you run it. Never commit the real password.
-- =====================================================================
CREATE USER priyanka_bank_powerbi PASSWORD '<set-your-own>';

GRANT USAGE ON SCHEMA gold TO priyanka_bank_powerbi;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO priyanka_bank_powerbi;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO priyanka_bank_powerbi;
