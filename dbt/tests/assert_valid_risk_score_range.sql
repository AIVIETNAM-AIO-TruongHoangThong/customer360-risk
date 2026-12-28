-- Fails if any risk_score falls outside [0, 100] or any fact_transactions amount <= 0
select
    customer_id as record_id,
    'INVALID_RISK_SCORE' as violation
from {{ ref('customer_360') }}
where risk_score < 0 or risk_score > 100

union all

select
    transaction_id as record_id,
    'NON_POSITIVE_AMOUNT' as violation
from {{ ref('fact_transactions') }}
where amount <= 0
