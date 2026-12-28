with source as (
    select
        *,
        row_number() over (
            partition by customer_id
            order by score_date desc, ingestion_timestamp desc
        ) as _rn
    from staging.credit_scores
    where customer_id is not null and credit_score between 300 and 850
)
select
    customer_id,
    credit_score,
    score_date,
    credit_history_length,
    number_of_accounts,
    total_debt,
    credit_utilization,
    ingestion_timestamp
from source
where _rn = 1
