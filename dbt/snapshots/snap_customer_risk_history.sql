{% snapshot snap_customer_risk_history %}

{{
    config(
        target_schema='snapshots',
        unique_key='customer_id',
        strategy='check',
        check_cols=['risk_score', 'risk_category', 'credit_score', 'credit_utilization']
    )
}}

select
    customer_id,
    risk_score,
    risk_category,
    credit_score,
    credit_utilization,
    debt_to_income_ratio,
    risk_factors,
    scoring_model_version,
    scored_at
from {{ ref('customer_360') }}

{% endsnapshot %}
