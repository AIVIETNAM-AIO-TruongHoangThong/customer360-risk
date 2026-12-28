-- Fails if any credit_score in dim_credit falls outside valid FICO bounds [300, 850]
select
    customer_id,
    credit_score
from {{ ref('dim_credit') }}
where credit_score < 300 or credit_score > 850
