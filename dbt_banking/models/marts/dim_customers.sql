-- models/gold/dim_customers.sql
{{ config(materialized='table') }}

select
    customer_sk,
    customer_id,
    full_name,
    city,
    iban,
    kyc_risk_tier,
    effective_from,
    effective_to,
    is_current,
    CURRENT_TIMESTAMP() AS _gold_updated_at
from {{ source('banking_silver', 'customers_clean') }}
where is_current = true