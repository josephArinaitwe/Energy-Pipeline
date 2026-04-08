{{
    config(
        materialized='table',
        cluster_by=["category_type", "category_value"]
    )
}}

/*
    Fact table: aggregated energy distribution by category.
    Provides pre-computed metrics for dashboard categorical charts:
    - By consumption period (Peak / Shoulder / Off-Peak)
    - By day type (Weekday / Weekend)
    - By sub-meter channel (Kitchen / Laundry / Climate / Unmetered)
*/

with by_consumption_period as (

    select
        'consumption_period' as category_type,
        consumption_period as category_value,
        count(*) as measurement_count,
        round(sum(global_active_power), 2) as total_active_power_kw,
        round(avg(global_active_power), 4) as avg_active_power_kw,
        round(sum(global_active_power * 1000.0 / 60.0), 2) as total_energy_wh,
        round(avg(voltage), 2) as avg_voltage,
        round(avg(global_intensity), 2) as avg_intensity
    from {{ ref('stg_household_power') }}
    group by consumption_period

),

by_day_type as (

    select
        'day_type' as category_type,
        case when weekend_flag then 'Weekend' else 'Weekday' end as category_value,
        count(*) as measurement_count,
        round(sum(global_active_power), 2) as total_active_power_kw,
        round(avg(global_active_power), 4) as avg_active_power_kw,
        round(sum(global_active_power * 1000.0 / 60.0), 2) as total_energy_wh,
        round(avg(voltage), 2) as avg_voltage,
        round(avg(global_intensity), 2) as avg_intensity
    from {{ ref('stg_household_power') }}
    group by weekend_flag

),

by_sub_meter as (

    select
        category_type,
        category_value,
        count(*) as measurement_count,
        cast(null as float64) as total_active_power_kw,
        cast(null as float64) as avg_active_power_kw,
        round(sum(energy_wh), 2) as total_energy_wh,
        cast(null as float64) as avg_voltage,
        cast(null as float64) as avg_intensity
    from {{ ref('stg_household_power') }}
    cross join unnest([
        struct('sub_meter_channel' as category_type, 'Kitchen' as category_value, sub_metering_1 as energy_wh),
        struct('sub_meter_channel', 'Laundry', sub_metering_2),
        struct('sub_meter_channel', 'Climate', sub_metering_3),
        struct('sub_meter_channel', 'Unmetered', unmetered_consumption_wh)
    ])
    group by category_type, category_value

)

select * from by_consumption_period
union all
select * from by_day_type
union all
select * from by_sub_meter
