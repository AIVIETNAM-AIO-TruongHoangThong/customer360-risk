{{ config(
    materialized='incremental',
    unique_key='transaction_id',
    incremental_strategy='delete+insert'
) }}

with customers as (
    select
        customer_id,
        customer_key
    from {{ ref('dim_customer') }}
),

{% if is_incremental() %}
    affected_customers as (
        select distinct stg.customer_id
        from {{ ref('stg_transactions') }} as stg
        where
            stg.ingestion_timestamp > (
                select coalesce(max(existing.ingestion_timestamp), timestamp '1970-01-01 00:00:00')
                from {{ this }} as existing
            )
    ),
{% endif %}

transactions as (
    select t.*
    from {{ ref('stg_transactions') }} as t
    {% if is_incremental() %}
        inner join affected_customers as ac on t.customer_id = ac.customer_id
    {% endif %}
),

enriched as (
    select
        t.transaction_id,
        t.customer_id,
        t.transaction_type,
        t.amount,
        date(t.transaction_timestamp) as transaction_date,
        t.transaction_timestamp,
        t.merchant_name,
        t.merchant_category,
        t.location_city,
        t.location_state,
        t.is_weekend,
        t.transaction_hour,
        t.is_online,
        t.is_fraud,
        t.ingestion_timestamp,
        row_number() over (
            partition by t.customer_id
            order by t.transaction_timestamp, t.transaction_id
        ) as transaction_sequence,
        sum(t.amount) over (
            partition by t.customer_id
            order by t.transaction_timestamp, t.transaction_id
            rows between unbounded preceding and current row
        ) as running_total,
        extract(
            day from (
                t.transaction_timestamp
                - lag(t.transaction_timestamp) over (
                    partition by t.customer_id
                    order by t.transaction_timestamp, t.transaction_id
                )
            )
        )::integer as days_since_last_transaction,
        t.amount - avg(t.amount) over (partition by t.customer_id) as amount_vs_avg,
        (t.amount > 500) as is_high_value
    from transactions as t
)

select
    e.transaction_id,
    c.customer_key,
    e.customer_id,
    e.transaction_type,
    e.amount,
    e.transaction_date,
    e.transaction_timestamp,
    e.merchant_name,
    e.merchant_category,
    e.location_city,
    e.location_state,
    e.is_weekend,
    e.transaction_hour,
    e.is_online,
    e.is_fraud,
    e.transaction_sequence,
    e.running_total,
    e.days_since_last_transaction,
    e.amount_vs_avg,
    e.is_high_value,
    e.ingestion_timestamp,
    current_timestamp as created_at
from enriched as e
inner join customers as c on e.customer_id = c.customer_id
