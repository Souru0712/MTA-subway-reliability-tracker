-- Delays outside [-3600, 7200] are schedule-anchoring artifacts, not real delays.
select
    trip_id,
    stop_id,
    service_date_ny,
    delay_computed
from {{ ref('stg_trip_updates') }}
where delay_computed not between -3600 and 7200
