{{ config(
    materialized='view'
) }}

-- AWS WAF Security Pillar (PII Governance):
-- Masks directly identifiable customer PII (name, email, phone, DOB) for BI consumers (bi_readonly).

select
    customer_key,
    customer_id,
    md5(lower(coalesce(email, ''))) as email_hash,
    left(name, 1) || '***' as masked_name,
    '***-***-' || right(coalesce(phone, '0000'), 4) as masked_phone,
    age,
    city,
    state,
    annual_income,
    income_bracket,
    employment_status,
    marital_status,
    customer_tenure_days,
    total_transactions,
    total_spent,
    avg_transaction_amount,
    max_transaction_amount,
    min_transaction_amount,
    transaction_amount_stddev,
    first_transaction_date,
    last_transaction_date,
    days_since_last_transaction,
    favorite_merchant_category,
    unique_merchant_categories,
    unique_merchants,
    online_transaction_pct,
    weekend_transaction_pct,
    fraud_count,
    fraud_amount,
    avg_transaction_hour,
    high_value_transaction_count,
    credit_score,
    credit_rating,
    credit_history_length,
    total_debt,
    credit_utilization,
    debt_to_income_ratio,
    risk_score,
    risk_category,
    risk_factors,
    scored_at,
    scoring_model_version,
    last_updated
from {{ ref('customer_360') }}
