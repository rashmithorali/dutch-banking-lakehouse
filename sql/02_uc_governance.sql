-- ============================================================================
-- 1. PII DATA CLASSIFICATION & GDPR TAGS (Unity Catalog)
-- ============================================================================
ALTER TABLE workspace.banking_gold.dim_customers
  ALTER COLUMN full_name SET TAGS ('pii' = 'full_name', 'gdpr_category' = 'personal_identifier');

ALTER TABLE workspace.banking_gold.dim_customers
  ALTER COLUMN iban SET TAGS ('pii' = 'iban', 'gdpr_category' = 'financial_identifier');

ALTER TABLE workspace.banking_gold.fct_transactions
  ALTER COLUMN sender_iban SET TAGS ('pii' = 'iban', 'gdpr_category' = 'financial_identifier');

ALTER TABLE workspace.banking_gold.fct_transactions
  ALTER COLUMN counterparty_iban SET TAGS ('pii' = 'iban', 'gdpr_category' = 'financial_identifier');

-- ============================================================================
-- 2. DYNAMIC COLUMN MASKING (Protect IBAN & Full Name from Non-Compliance Roles)
-- ============================================================================
CREATE OR REPLACE FUNCTION workspace.banking_gold.mask_iban(iban_val STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('compliance_officers') THEN iban_val
  WHEN iban_val IS NULL THEN NULL
  ELSE CONCAT(LEFT(iban_val, 4), '********', RIGHT(iban_val, 4))
END;

CREATE OR REPLACE FUNCTION workspace.banking_gold.mask_name(name_val STRING)
RETURNS STRING
RETURN CASE
  WHEN is_account_group_member('compliance_officers') THEN name_val
  WHEN name_val IS NULL THEN NULL
  ELSE CONCAT(LEFT(name_val, 1), '*** (REDACTED)')
END;

ALTER TABLE workspace.banking_gold.dim_customers
  ALTER COLUMN iban SET MASK workspace.banking_gold.mask_iban;

ALTER TABLE workspace.banking_gold.dim_customers
  ALTER COLUMN full_name SET MASK workspace.banking_gold.mask_name;

ALTER TABLE workspace.banking_gold.fct_transactions
  ALTER COLUMN sender_iban SET MASK workspace.banking_gold.mask_iban;

-- ============================================================================
-- 3. ROW-LEVEL SECURITY (RLS) BY REGIONAL JURISDICTION
-- ============================================================================
CREATE OR REPLACE FUNCTION workspace.banking_gold.rls_city_access(city_val STRING)
RETURNS BOOLEAN
RETURN
  is_account_group_member('compliance_officers')
  OR (is_account_group_member('nl_randstad_analysts') AND city_val IN ('Amsterdam', 'Utrecht', 'Rotterdam', 'Den Haag'));

ALTER TABLE workspace.banking_gold.dim_customers
  SET ROW FILTER workspace.banking_gold.rls_city_access ON (city);

-- ============================================================================
-- 4. GRANULAR RBAC (Least-Privilege Grants)
-- ============================================================================
-- Note: In enterprise workspaces, grant to account-level groups (`aml_analysts`, `bi_consumers`).
GRANT USE CATALOG ON CATALOG workspace TO `account users`;
GRANT USE SCHEMA ON SCHEMA workspace.banking_gold TO `account users`;
GRANT SELECT ON TABLE workspace.banking_gold.mart_aml_daily_summary TO `account users`;

-- ============================================================================
-- 5. GDPR AUDIT LOG TRACEABILITY (Enterprise System Tables)
-- ============================================================================
-- Queries Unity Catalog access logs for PII table reads and schema changes.
-- (Requires system.access.audit enabled on the workspace metastore.)
/*
SELECT
  event_time,
  user_identity.email AS user_email,
  action_name,
  request_params.full_name_arg AS accessed_table,
  source_ip_address
FROM system.access.audit
WHERE request_params.full_name_arg LIKE 'workspace.banking_gold.%'
  AND action_name IN ('getTable', 'commandSubmit', 'generateTemporaryTableCredential')
ORDER BY event_time DESC
LIMIT 50;
*/