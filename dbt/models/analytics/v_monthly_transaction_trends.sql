{{ config(
    materialized='view'
) }}

select
    date_trunc('month', transaction_date)::date as month,
    count(*) as transaction_count,
    sum(amount) as total_volume,
    avg(amount) as avg_transaction_amount,
    count(distinct customer_id) as active_customers,
    sum(case when is_fraud then 1 else 0 end) as fraud_count
from {{ ref('fact_transactions') }}
where transaction_date >= current_date - interval '24 months'
group by date_trunc('month', transaction_date)
order by month
