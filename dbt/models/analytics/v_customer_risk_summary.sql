{{ config(
    materialized='view'
) }}

select
    risk_category,
    count(*) as customer_count,
    round(
        count(*)::numeric / nullif(sum(count(*)) over (), 0) * 100,
        2
    ) as percentage,
    round(avg(risk_score)::numeric, 2) as avg_risk_score,
    round(avg(credit_score)::numeric, 2) as avg_credit_score,
    round(avg(annual_income)::numeric, 2) as avg_income,
    round(avg(total_spent)::numeric, 2) as avg_total_spent
from {{ ref('v_customer_360_masked') }}
group by risk_category
order by
    case risk_category
        when 'Very Low' then 1
        when 'Low' then 2
        when 'Medium' then 3
        when 'High' then 4
        else 5
    end
