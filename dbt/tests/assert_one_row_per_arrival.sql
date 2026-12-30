-- Staging must hold one row per arrival; duplicates mean dedup broke or the LIKE schedule join fanned out.
select
    trip_id,
    stop_id,
    service_date_ny,
    count(*) as n_rows
from {{ ref('stg_trip_updates') }}
group by trip_id, stop_id, service_date_ny
having count(*) > 1
