-- Staging model: cleans and types the raw container telemetry feed.
-- This is the model your mid-project review needs to see compile + run.

with source as (

    select *
    from {{ source('raw', 'container_telemetry_raw') }}

),

cleaned as (

    select
        event_id,
        container_id,
        cargo_type,
        cast(temperature_c as float)        as temperature_c,
        cast(humidity_pct as float)         as humidity_pct,
        cast(vibration_g as float)          as vibration_g,
        cast(event_timestamp as timestamp) as event_timestamp,
        loaded_at

    from source
    where container_id is not null
      and event_timestamp is not null

)

select * from cleaned
