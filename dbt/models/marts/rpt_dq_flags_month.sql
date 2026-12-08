-- Data quality page: how often each rule fired, per month and service.
select
    _period as year_month,
    service,
    flag,
    count(*) as rows_flagged
from {{ source('silver', 'trips') }}
lateral view explode(dq_flags) f as flag
group by _period, service, flag