select 1
from {{ ref('fulfillment_kpis') }} k
cross join (select sum(revenue) revenue from {{ source('gold', 'fact_order') }}) f
where abs(k.revenue - f.revenue) > 0.001

