-- Saturday and Sunday must be 'weekend', all other days 'weekday'. Uses day names so it can't share a numbering mistake with the model.
select
    service_date_ny,
    day_type,
    count(*) as n_rows
from {{ ref('stg_trip_updates') }}
where day_type <> case when left(dayname(service_date_ny), 3) in ('Sat', 'Sun') then 'weekend' else 'weekday' end
group by service_date_ny, day_type
