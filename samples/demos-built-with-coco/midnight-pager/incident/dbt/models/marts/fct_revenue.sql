{{ config(materialized='incremental', unique_key=['order_date','region']) }}
select o.order_date, o.region, count(*) as orders,
       round(sum(o.amount * f.usd_rate), 2) as revenue_usd
from {{ ref('stg_orders') }} o
join {{ ref('stg_fx_rates') }} f          -- PR #482: was LEFT JOIN
  on f.rate_date = o.order_date and f.currency = o.currency
{% if is_incremental() %} where o.order_date >= (select max(order_date) from {{ this }}) {% endif %}
group by 1, 2
