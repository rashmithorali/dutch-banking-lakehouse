{{
    config(
        materialized='incremental',
        unique_key='tx_id',
        incremental_strategy='merge',
        on_schema_change='append_new_columns'
    )
}}

WITH silver_tx AS (
    SELECT *
    FROM {{ source('banking_silver', 'transactions_clean') }}
    {% if is_incremental() %}
      {% if var('backfill_from', none) is not none %}
        WHERE _silver_updated_at >= TIMESTAMP('{{ var("backfill_from") }}')
      {% else %}
        WHERE _silver_updated_at > (SELECT COALESCE(MAX(_silver_updated_at), TIMESTAMP('1900-01-01')) FROM {{ this }})
      {% endif %}
    {% endif %}

),

sanctions AS (
    SELECT
        flagged_iban,
        risk_score AS sanction_risk_score,
        reason AS sanction_reason
    FROM {{ source('banking_silver', 'sanctions_clean') }}
),

customers AS (
    SELECT
        customer_id,
        iban,
        kyc_risk_tier
    FROM {{ source('banking_silver', 'customers_clean') }}
    where is_current = true
)

SELECT
    t.tx_id,
    c.customer_id,
    t.iban AS sender_iban,
    t.counterparty_iban,
    t.amount_eur,
    t.payment_method,
    t.merchant_description,
    t.status,
    COALESCE(c.kyc_risk_tier, 'UNKNOWN') AS sender_kyc_risk_tier,
    CASE WHEN s.flagged_iban IS NOT NULL THEN TRUE ELSE FALSE END AS is_sanctions_hit,
    COALESCE(s.sanction_risk_score, 0) AS sanction_risk_score,
    s.sanction_reason,
    t.event_timestamp,
    DATE(t.event_timestamp) AS tx_date,
    t._silver_updated_at,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM silver_tx t
LEFT JOIN customers c
    ON t.iban = c.iban
LEFT JOIN sanctions s
    ON t.counterparty_iban = s.flagged_iban