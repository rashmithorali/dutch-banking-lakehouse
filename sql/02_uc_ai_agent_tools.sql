-- 1. Spending & Volume Breakdown by AI-Enriched Category
CREATE OR REPLACE FUNCTION workspace.banking_gold.get_spending_by_category(
  target_category STRING COMMENT 'Spending category such as Groceries & Retail, Public Transit, P2P Transfer, Housing & Utilities, or High-Value Review'
)
RETURNS TABLE (
  spending_category STRING,
  transaction_count BIGINT,
  total_volume_eur DECIMAL(18, 2),
  avg_ticket_eur DECIMAL(18, 2)
)
COMMENT 'Returns aggregated transaction count, total EUR volume, and average ticket size for a specific AI-classified spending category.'
RETURN
  SELECT
    spending_category,
    COUNT(*) AS transaction_count,
    ROUND(SUM(amount_eur), 2) AS total_volume_eur,
    ROUND(AVG(amount_eur), 2) AS avg_ticket_eur
  FROM workspace.banking_gold.mart_transaction_enrichment
  WHERE LOWER(spending_category) = LOWER(target_category)
  GROUP BY spending_category;

-- 2. High-Value AML / Compliance Review Lookup (No raw PII returned)
CREATE OR REPLACE FUNCTION workspace.banking_gold.get_high_value_transactions(
  min_amount_eur DOUBLE COMMENT 'Minimum transaction amount in EUR to flag for AML compliance review, e.g., 5000.0'
)
RETURNS TABLE (
  transaction_id STRING,
  customer_id STRING,
  transaction_timestamp TIMESTAMP,
  amount_eur DECIMAL(18, 2),
  payment_method STRING,
  spending_category STRING
)
COMMENT 'Lists transactions above a specified EUR threshold for AML review without exposing raw customer PII.'
RETURN
  SELECT
    transaction_id,
    customer_id,
    transaction_timestamp,
    amount_eur,
    payment_method,
    spending_category
  FROM workspace.banking_gold.mart_transaction_enrichment
  WHERE amount_eur >= min_amount_eur
  ORDER BY amount_eur DESC
  LIMIT 20;

-- 3. Masked Customer Profile Lookup (Inherits Unity Catalog PII Masking & RLS)
CREATE OR REPLACE FUNCTION workspace.banking_gold.get_masked_customer_summary(
  target_customer_id STRING COMMENT 'Unique customer identifier, e.g., CUST-0001'
)
RETURNS TABLE (
  customer_id STRING,
  full_name STRING,
  iban STRING,
  region STRING,
  kyc_status STRING
)
COMMENT 'Retrieves a single customer profile while enforcing Unity Catalog dynamic PII masking on IBAN/BSN and regional Row-Level Security.'
RETURN
  SELECT
    customer_id,
    full_name,
    iban,
    region,
    kyc_status
  FROM workspace.banking_gold.dim_customers
  WHERE customer_id = target_customer_id;