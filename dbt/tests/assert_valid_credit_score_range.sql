select
    customer_id,
    credit_score
from {{ ref('dim_credit') }}
where credit_score < 300 or credit_score > 850
