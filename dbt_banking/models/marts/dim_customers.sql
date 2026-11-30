SELECT
    customer_id,
    full_name,
    iban,
    city,
    kyc_risk_tier,
    updated_at AS kyc_last_updated_at,
    dbt_valid_from AS valid_from,
    CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM {{ ref('snap_customers') }}
WHERE dbt_valid_to IS NULL