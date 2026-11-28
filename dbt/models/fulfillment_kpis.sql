select
  sum(revenue) as revenue,
  avg(cycle_time_hours) as avg_cycle_time_hours,
  avg(case when is_on_time then 1.0 else 0.0 end) as on_time_delivery_rate,
  avg(case when is_cancelled then 1.0 else 0.0 end) as cancellation_rate,
  count(*) as order_count
from {{ source('gold', 'fact_order') }}

