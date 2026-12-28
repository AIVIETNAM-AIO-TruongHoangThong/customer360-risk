with source as (
    select
        *,
        row_number() over (
            partition by transaction_id
            order by ingestion_timestamp desc
        ) as _rn
    from staging.transactions
    where transaction_id is not null and amount > 0
)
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
    ingestion_timestamp
from source
where _rn = 1
