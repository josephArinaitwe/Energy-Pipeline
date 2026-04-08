{{
    config(
        materialized='view'
    )
}}

with source as (

    select * from {{ source('energy_raw', 'raw_household_power') }}

),

cleaned as (

    select
        datetime,
        cast(Global_active_power as float64) as global_active_power,
        cast(Global_reactive_power as float64) as global_reactive_power,
        cast(Voltage as float64) as voltage,
        cast(Global_intensity as float64) as global_intensity,
        cast(Sub_metering_1 as float64) as sub_metering_1,
        cast(Sub_metering_2 as float64) as sub_metering_2,
        cast(Sub_metering_3 as float64) as sub_metering_3,

        -- Derived date/time fields
        date(datetime) as date,
        extract(hour from datetime) as hour,
        format_date('%A', date(datetime)) as day_name,
        extract(month from datetime) as month,
        extract(year from datetime) as year,

        -- Weekend flag
        case
            when extract(dayofweek from datetime) in (1, 7) then true
            else false
        end as weekend_flag,

        -- Consumption period based on hour of day
        -- Peak: 17-21, Shoulder: 7-17, Off-Peak: 21-7
        case
            when extract(hour from datetime) >= 17 and extract(hour from datetime) < 21 then 'Peak'
            when extract(hour from datetime) >= 7 and extract(hour from datetime) < 17 then 'Shoulder'
            else 'Off-Peak'
        end as consumption_period,

        -- Unmetered consumption (active energy not captured by sub-meters)
        (Global_active_power * 1000.0 / 60.0)
            - coalesce(Sub_metering_1, 0)
            - coalesce(Sub_metering_2, 0)
            - coalesce(Sub_metering_3, 0)
        as unmetered_consumption_wh

    from source
    where datetime is not null

)

select * from cleaned
