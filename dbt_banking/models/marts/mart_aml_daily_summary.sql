SELECT
    tx_date,
    payment_method,
    sender_kyc_risk_tier,
    COUNT(tx_id) AS total_tx_count,
    ROUND(SUM(amount_eur), 2) AS total_volume_eur,
    SUM(CASE WHEN is_sanctions_hit THEN 1 ELSE 0 END) AS flagged_sanctions_tx_count,
    ROUND(SUM(CASE WHEN is_sanctions_hit THEN amount_eur ELSE 0 END), 2) AS flagged_sanctions_volume_eur,
    CURRENT_TIMESTAMP() AS _gold_updated_at
FROM {{ ref('fct_transactions') }}
WHERE status = 'COMPLETED'
GROUP BY 1, 2, 3