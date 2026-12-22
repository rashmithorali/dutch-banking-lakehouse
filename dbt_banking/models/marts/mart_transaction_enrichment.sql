{{
  config(
    materialized='incremental',
    unique_key='tx_id',
    incremental_stratergy='merge',
    tags=['mart', 'ai_enrichment']
  )
}}

WITH base_transactions AS (
    SELECT
        tx_id,
        customer_id,
        event_timestamp,
        amount_eur,
        payment_method,
        COALESCE(merchant_description, payment_method , 'Unknown Transaction') AS raw_narrative
    FROM {{ ref('fct_transactions') }}
    {% if is_incremental() %}
    WHERE _gold_updated_at > (SELECT COALESCE(MAX(_mart_updated_at), '1900-01-01') FROM {{ this }})
    {% endif %}
)

SELECT
    tx_id,
    customer_id,
    event_timestamp,
    amount_eur,
    payment_method,
    raw_narrative,
    -- Toggle between Databricks Mosaic AI (ai_classify) and deterministic fallback
    {% if var('enable_ai_functions', false) %}
        ai_classify(
            raw_narrative,
            '["Groceries & Retail", "Public Transit", "P2P Transfer", "Housing & Utilities", "High-Value Review"]'
        ):response[0]::STRING AS spending_category,
        'mosaic_ai_classify' AS enrichment_engine
    {% else %}
        CASE
            WHEN LOWER(raw_narrative) LIKE '%albert heijn%' OR LOWER(raw_narrative) LIKE '%jumbo%' THEN 'Groceries & Retail'
            WHEN LOWER(raw_narrative) LIKE '%ns %' OR LOWER(raw_narrative) LIKE '%ovpay%' THEN 'Public Transit'
            WHEN LOWER(raw_narrative) LIKE '%tikkie%' OR payment_method = 'Tikkie' THEN 'P2P Transfer'
            WHEN amount_eur >= 5000 THEN 'High-Value Review'
            ELSE 'Housing & Utilities'
        END AS spending_category,
        'deterministic_sql_fallback' AS enrichment_engine
    {% endif %},
    CURRENT_TIMESTAMP() AS _mart_updated_at

FROM base_transactions      