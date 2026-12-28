with source as (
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
        created_date,
        _batch_id,
        ingestion_timestamp,
        row_number() over (
            partition by customer_id
            order by ingestion_timestamp desc, created_date desc
        ) as _rn
    from {{ source('raw', 'customers') }}
    where
        customer_id is not null
        and email is not null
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
    _batch_id,
    ingestion_timestamp
from source
where _rn = 1
