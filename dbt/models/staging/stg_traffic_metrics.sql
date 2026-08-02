select
    window_start,
    window_end,
    zone_latitude,
    zone_longitude,
    vessel_count,
    avg_speed_over_ground,
    ingestion_date
from {{ source('gold', 'traffic_metrics') }}
