-- Percentiles must be non-decreasing; a violation means a percentile column is mislabeled or miscomputed.
select
    week,
    route_id,
    day_type,
    time_period,
    p50_delay_sec,
    p90_delay_sec,
    p95_delay_sec
from {{ ref('mart_line_reliability') }}
where p50_delay_sec > p90_delay_sec
   or p90_delay_sec > p95_delay_sec
