{{ config(
    materialized='table',
    grants={'select': []}
) }}

-- Internal Customer 360 table containing raw PII.
-- BI users (bi_readonly) MUST query analytics.v_customer_360_masked instead.

with customers as (
    select * from {{ ref('dim_customer') }}
),

credit as (
    select * from {{ ref('dim_credit') }}
),

transactions as (
    select * from {{ ref('fact_transactions') }}
),

transaction_metrics as (
    select
        customer_id,
        count(transaction_id)::integer as total_transactions,
        coalesce(sum(amount), 0.0)::double precision as total_spent,
        coalesce(avg(amount), 0.0)::double precision as avg_transaction_amount,
        coalesce(max(amount), 0.0)::double precision as max_transaction_amount,
        coalesce(min(amount), 0.0)::double precision as min_transaction_amount,
        coalesce(stddev(amount), 0.0)::double precision as transaction_amount_stddev,
        min(transaction_date) as first_transaction_date,
        max(transaction_date) as last_transaction_date,
        (current_date - max(transaction_date))::integer as days_since_last_transaction,
        mode() within group (order by merchant_category) as favorite_merchant_category,
        count(distinct merchant_category)::integer as unique_merchant_categories,
        count(distinct merchant_name)::integer as unique_merchants,
        coalesce(
            sum(case when is_online then 1 else 0 end)::double precision / nullif(count(*), 0),
            0.0
        ) as online_transaction_pct,
        coalesce(
            sum(case when is_weekend then 1 else 0 end)::double precision / nullif(count(*), 0),
            0.0
        ) as weekend_transaction_pct,
        coalesce(sum(case when is_fraud then 1 else 0 end), 0)::integer as fraud_count,
        coalesce(sum(case when is_fraud then amount else 0.0 end), 0.0)::double precision as fraud_amount,
        coalesce(avg(transaction_hour), 0.0)::double precision as avg_transaction_hour,
        coalesce(sum(case when amount > 500 then 1 else 0 end), 0)::integer as high_value_transaction_count
    from transactions
    group by customer_id
),

customer_360_base as (
    select
        c.customer_key,
        c.customer_id,
        c.name,
        c.email,
        c.phone,
        c.date_of_birth,
        c.age,
        c.city,
        c.state,
        c.annual_income,
        c.income_bracket,
        c.job_title,
        c.employment_status,
        c.marital_status,
        c.customer_tenure_days,
        coalesce(tm.total_transactions, 0) as total_transactions,
        coalesce(tm.total_spent, 0.0) as total_spent,
        coalesce(tm.avg_transaction_amount, 0.0) as avg_transaction_amount,
        coalesce(tm.max_transaction_amount, 0.0) as max_transaction_amount,
        coalesce(tm.min_transaction_amount, 0.0) as min_transaction_amount,
        coalesce(tm.transaction_amount_stddev, 0.0) as transaction_amount_stddev,
        tm.first_transaction_date,
        tm.last_transaction_date,
        coalesce(tm.days_since_last_transaction, 9999) as days_since_last_transaction,
        tm.favorite_merchant_category,
        coalesce(tm.unique_merchant_categories, 0) as unique_merchant_categories,
        coalesce(tm.unique_merchants, 0) as unique_merchants,
        coalesce(tm.online_transaction_pct, 0.0) as online_transaction_pct,
        coalesce(tm.weekend_transaction_pct, 0.0) as weekend_transaction_pct,
        coalesce(tm.fraud_count, 0) as fraud_count,
        coalesce(tm.fraud_amount, 0.0) as fraud_amount,
        coalesce(tm.avg_transaction_hour, 0.0) as avg_transaction_hour,
        coalesce(tm.high_value_transaction_count, 0) as high_value_transaction_count,
        coalesce(cr.credit_score, 300) as credit_score,
        coalesce(cr.credit_rating, 'Poor') as credit_rating,
        coalesce(cr.credit_history_length, 0) as credit_history_length,
        coalesce(cr.total_debt, 0.0) as total_debt,
        coalesce(cr.credit_utilization, 0.0) as credit_utilization,
        coalesce(cr.debt_to_income_ratio, 0.0) as debt_to_income_ratio
    from customers as c
    left join credit as cr on c.customer_key = cr.customer_key
    left join transaction_metrics as tm on c.customer_id = tm.customer_id
),

risk_scored as (
    select
        *,
        least(
            greatest(
                (
                    ((850.0 - coalesce(credit_score, 600)) / 850.0 * 40.0)
                    + (least(coalesce(credit_utilization, 0.5), 1.0) * 20.0)
                    + (least(coalesce(debt_to_income_ratio, 0.2) / 0.5, 1.0) * 25.0)
                    + (least(coalesce(transaction_amount_stddev, 100.0) / 1000.0, 1.0) * 10.0)
                    + (least(coalesce(days_since_last_transaction, 0) / 180.0, 1.0) * 5.0)
                ),
                0.0
            ),
            100.0
        )::numeric(5, 2) as risk_score
    from customer_360_base
)

select
    customer_key::varchar(64) as customer_key,
    customer_id::varchar(64) as customer_id,
    name::varchar(255) as name,
    email::varchar(255) as email,
    phone::varchar(30) as phone,
    date_of_birth,
    age,
    city::varchar(100) as city,
    state::varchar(100) as state,
    annual_income,
    income_bracket::varchar(50) as income_bracket,
    job_title::varchar(255) as job_title,
    employment_status::varchar(50) as employment_status,
    marital_status::varchar(50) as marital_status,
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
    favorite_merchant_category::varchar(100) as favorite_merchant_category,
    unique_merchant_categories,
    unique_merchants,
    online_transaction_pct,
    weekend_transaction_pct,
    fraud_count,
    fraud_amount,
    avg_transaction_hour,
    high_value_transaction_count,
    credit_score,
    credit_rating::varchar(20) as credit_rating,
    credit_history_length,
    total_debt,
    credit_utilization,
    debt_to_income_ratio,
    risk_score,
    case
        when risk_score < 20.0 then 'Very Low'
        when risk_score < 40.0 then 'Low'
        when risk_score < 60.0 then 'Medium'
        when risk_score < 80.0 then 'High'
        else 'Very High'
    end::varchar(20) as risk_category,
    array_remove(
        array[
            case when credit_score < 600 then 'Low Credit Score' end,
            case when credit_utilization > 0.8 then 'High Credit Utilization' end,
            case when debt_to_income_ratio > 0.4 then 'High Debt to Income' end,
            case when total_spent > 10000 then 'High Spending Volume' end,
            case when annual_income < 30000 then 'Low Income' end,
            case when days_since_last_transaction > 90 then 'Inactive Customer' end,
            case when fraud_count > 0 then 'Fraud History' end,
            case when transaction_amount_stddev > 500 then 'High Transaction Volatility' end
        ],
        null
    ) as risk_factors,
    current_timestamp as scored_at,
    'SQL Risk Model v2.0'::varchar(50) as scoring_model_version,
    current_timestamp as last_updated
from risk_scored
