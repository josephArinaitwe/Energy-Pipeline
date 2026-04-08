{{
    config(
        materialized='table',
        partition_by={
            "field": "date",
            "data_type": "date",
            "granularity": "month"
        },
        cluster_by=["year", "month"]
    )
}}

/*
    Fact table: daily aggregated energy metrics.
    Partitioned by date for efficient dashboard date-range filtering.
    Clustered by year, month for time-series grouping.
*/

select
    date,
    min(year) as year,
    min(month) as month,
    min(day_name) as day_name,
    min(weekend_flag) as weekend_flag,

    -- Power aggregates
    round(sum(global_active_power), 2) as total_global_active_power,
    round(avg(global_active_power), 4) as avg_global_active_power,
    round(max(global_active_power), 4) as max_global_active_power,

    -- Voltage & intensity
    round(avg(voltage), 2) as avg_voltage,
    round(avg(global_intensity), 2) as avg_intensity,

    -- Sub-metering totals (watt-hours)
    round(sum(coalesce(sub_metering_1, 0)), 2) as total_sub_metering_1,
    round(sum(coalesce(sub_metering_2, 0)), 2) as total_sub_metering_2,
    round(sum(coalesce(sub_metering_3, 0)), 2) as total_sub_metering_3,

    -- Derived
    round(sum(coalesce(sub_metering_1, 0)
        + coalesce(sub_metering_2, 0)
        + coalesce(sub_metering_3, 0)), 2) as total_sub_metering_all,
    round(sum(global_active_power * 1000.0 / 60.0), 2) as total_active_energy_wh,
    round(sum(unmetered_consumption_wh), 2) as total_unmetered_wh,

    -- Record count (minutes measured that day)
    count(*) as measurement_count

from {{ ref('stg_household_power') }}
group by date
