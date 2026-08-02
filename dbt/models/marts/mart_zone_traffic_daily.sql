with aggregated as (

    select
        zone_latitude,
        zone_longitude,
        ingestion_date,
        sum(vessel_count) as vessel_count,
        sum(avg_speed_over_ground * vessel_count) / nullif(sum(vessel_count), 0) as avg_speed_over_ground
    from {{ ref('stg_traffic_metrics') }}
    group by zone_latitude, zone_longitude, ingestion_date

)

select
    cast(zone_latitude as varchar) || '_' || cast(zone_longitude as varchar) || '_' || cast(ingestion_date as varchar) as zone_day_key,
    zone_latitude,
    zone_longitude,
    ingestion_date,
    vessel_count,
    avg_speed_over_ground
from aggregated
