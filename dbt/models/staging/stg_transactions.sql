with source as (
    select
        transaction_id,
        customer_id,
        transaction_type,
        amount,
        timestamp as transaction_timestamp,
        merchant_name,
        merchant_category,
        location_city,
        location_state,
        is_weekend,
        hour as transaction_hour,
        is_online,
        is_fraud,
        _batch_id,
        ingestion_timestamp,
        row_number() over (
            partition by transaction_id
            order by ingestion_timestamp desc
        ) as _rn
    from {{ source('raw', 'transactions') }}
    where
        transaction_id is not null
        and customer_id is not null
        and amount > 0
)

select
    transaction_id,
    customer_id,
    transaction_type,
    amount,
    transaction_timestamp,
    merchant_name,
    merchant_category,
    location_city,
    location_state,
    is_weekend,
    transaction_hour,
    is_online,
    is_fraud,
    _batch_id,
    ingestion_timestamp
from source
where _rn = 1
