{% snapshot snap_dim_credit %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_id',
        strategy='check',
        check_cols=['credit_score', 'credit_rating', 'total_debt', 'credit_utilization']
    )
}}

select
    customer_key,
    customer_id,
    credit_score,
    credit_rating,
    score_date,
    credit_history_length,
    number_of_accounts,
    total_debt,
    credit_utilization,
    debt_to_income_ratio,
    utilization_risk_level,
    high_debt_burden
from {{ ref('dim_credit') }}

{% endsnapshot %}
