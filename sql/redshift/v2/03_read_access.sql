-- =====================================================================
-- Read-only access to gold_v2 (run once in Query Editor v2 as admin, AFTER 01_create_star_schema_v2.sql)
-- =====================================================================
-- 1. Power BI: the same read-only user as in v1 may now also read gold_v2
GRANT USAGE ON SCHEMA gold_v2 TO priyanka_bank_powerbi;
GRANT SELECT ON ALL TABLES IN SCHEMA gold_v2 TO priyanka_bank_powerbi;

-- 2. API container (ECS / EKS): logs in with its IAM role, so it has no password at all
CREATE USER "IAMR:priyanka-bank-v2-api-role" PASSWORD DISABLE;
GRANT USAGE ON SCHEMA gold_v2 TO "IAMR:priyanka-bank-v2-api-role";
GRANT SELECT ON ALL TABLES IN SCHEMA gold_v2 TO "IAMR:priyanka-bank-v2-api-role";
