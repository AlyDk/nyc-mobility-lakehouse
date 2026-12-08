-- Data quality page: total, valid and invalid rows per month and service (silver keeps invalid rows).
select
    _period as year_month,
    service,
    count(*) as rows_total,
    sum(case when is_valid then 1 else 0 end) as rows_valid,
    sum(case when is_valid then 0 else 1 end) as rows_invalid,
    sum(case when is_flex_fare then 1 else 0 end) as rows_flex_fare
from {{ source('silver', 'trips') }}
group by _period, service