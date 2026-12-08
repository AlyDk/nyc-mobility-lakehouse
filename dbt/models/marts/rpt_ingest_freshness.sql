-- Freshness page: latest load per service and month from the Bronze manifest.
select service, period as year_month, rows_source, rows_written, status, seconds, ingested_at
from (
    select *, row_number() over (partition by service, period order by ingested_at desc) as rn
    from {{ source('ops', 'ingest_manifest') }}
)
where rn = 1