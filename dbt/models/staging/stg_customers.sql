with source as (
    select
        *,
        row_number() over (
            partition by customer_id
            order by ingestion_timestamp desc, created_date desc
        ) as _rn
    from staging.customers
    where customer_id is not null and email is not null
)
select
    customer_id,
    name,
    date_of_birth,
    address,
    city,
    state,
    zip_code,
    phone,
    email,
    annual_income,
    job_title,
    employment_status,
    marital_status,
    created_date as customer_since,
    ingestion_timestamp
from source
where _rn = 1
