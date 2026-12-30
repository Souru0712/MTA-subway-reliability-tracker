-- Buckets under 30 arrivals must be suppressed; their percentiles are single-train noise.
select
    week,
    route_id,
    day_type,
    time_period,
    arrivals
from {{ ref('mart_line_reliability') }}
where arrivals < 30
