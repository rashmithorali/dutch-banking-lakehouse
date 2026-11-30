{% snapshot snap_customers %}

{{
    config(
      target_schema='banking_gold',
      unique_key='customer_id',
      strategy='timestamp',
      updated_at='updated_at',
      invalidate_hard_deletes=True
    )
}}

SELECT
    customer_id,
    full_name,
    iban,
    city,
    kyc_risk_tier,
    updated_at
FROM {{ source('banking_silver', 'customers_clean') }}

{% endsnapshot %}