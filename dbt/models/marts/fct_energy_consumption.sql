{{
    config(
        materialized='table',
        partition_by={
            "field": "date",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by=["consumption_period", "hour"]
    )
}}

/*
    Fact table: minute-level (or hourly if needed) energy consumption metrics.
    Partitioned by date (month granularity) for efficient time-range queries.
    Clustered by consumption_period and hour for dashboard filtering.
*/

select
    datetime,
    date,
    year,
    month,
    hour,
    day_name,
    weekend_flag,
    consumption_period,
    global_active_power,
    global_reactive_power,
    voltage,
    global_intensity,
    sub_metering_1,
    sub_metering_2,
    sub_metering_3,
    unmetered_consumption_wh,

    -- Total sub-metered consumption
    coalesce(sub_metering_1, 0)
        + coalesce(sub_metering_2, 0)
        + coalesce(sub_metering_3, 0)
    as total_sub_metering_wh,

    -- Active energy per minute in watt-hour
    global_active_power * 1000.0 / 60.0 as active_energy_wh

from {{ ref('stg_household_power') }}
