SELECT
        tx_id,
        customer_id,
        event_timestamp,
        amount_eur,
        payment_method,
        COALESCE(merchant_description, payment_method , 'Unknown Transaction') AS raw_narrative
    FROM {{ ref('fct_transactions') }}