id: energy_pipeline
namespace: energy

description: |
  End-to-end batch pipeline for Household Energy Consumption data.
  1. Downloads UCI dataset → cleans → uploads CSV to GCS data lake
  2. Creates raw BigQuery table from GCS
  3. Runs dbt transformations (staging + mart models)
  Pipeline is designed to run once for initial load, then scheduled for updates.

variables:
  gcs_bucket: "energy-data-lake-awesome-sylph-483909-f5"
  gcp_project: "awesome-sylph-483909-f5"
  bq_dataset_raw: "energy_raw"
  bq_dataset_prod: "energy_prod"

tasks:
  - id: ingest_to_gcs_and_bigquery
    type: io.kestra.plugin.scripts.python.Script
    description: Download UCI dataset, clean it, upload CSV to GCS, create raw BQ table
    taskRunner:
      type: io.kestra.plugin.scripts.runner.docker.Docker
    containerImage: python:3.11-slim
    inputFiles:
      gcp-creds.json: "{{ secret('GCP_CREDS') }}"
    env:
      GOOGLE_APPLICATION_CREDENTIALS: "{{ workingDir }}/gcp-creds.json"
    beforeCommands:
      - pip install -q requests pandas google-cloud-storage google-cloud-bigquery pyarrow db-dtypes
    script: |
      import io
      import os
      import tempfile
      import zipfile

      import pandas as pd
      import requests
      from google.cloud import bigquery, storage

      DATASET_URL = (
          "https://archive.ics.uci.edu/static/public/235/"
          "individual+household+electric+power+consumption.zip"
      )

      bucket_name = "{{ vars.gcs_bucket }}"
      project = "{{ vars.gcp_project }}"
      dataset = "{{ vars.bq_dataset_raw }}"

      # --- Download & extract ---
      print("Downloading dataset from UCI...")
      response = requests.get(DATASET_URL, timeout=300)
      response.raise_for_status()
      print(f"Downloaded {len(response.content) / 1024 / 1024:.1f} MB")

      with zipfile.ZipFile(io.BytesIO(response.content)) as zf:
          txt_name = [n for n in zf.namelist() if n.endswith(".txt")][0]
          with zf.open(txt_name) as f:
              df = pd.read_csv(f, sep=";", na_values=["?"], low_memory=False)

      print(f"Loaded {len(df):,} rows")

      # --- Clean ---
      df["datetime"] = pd.to_datetime(
          df["Date"] + " " + df["Time"],
          format="%d/%m/%Y %H:%M:%S",
          errors="coerce"
      )
      df = df.drop(columns=["Date", "Time"])
      measurement_cols = [
          "Global_active_power", "Global_reactive_power", "Voltage",
          "Global_intensity", "Sub_metering_1", "Sub_metering_2", "Sub_metering_3"
      ]
      df = df.dropna(subset=measurement_cols, how="all")
      df = df[["datetime"] + measurement_cols]
      print(f"Cleaned to {len(df):,} rows")

      # --- Upload CSV to GCS ---
      with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as tmp:
          df.to_csv(tmp.name, index=False)
          client = storage.Client()
          bucket = client.bucket(bucket_name)
          blob = bucket.blob("raw/household_power_consumption.csv")
          blob.upload_from_filename(tmp.name, content_type="text/csv")
          os.unlink(tmp.name)
      print(f"Uploaded to gs://{bucket_name}/raw/household_power_consumption.csv")

      # --- Create BigQuery tables ---
      bq_client = bigquery.Client(project=project)

      ext_sql = f"""
      CREATE OR REPLACE EXTERNAL TABLE `{project}.{dataset}.raw_household_power_ext`
      OPTIONS (
        format = 'CSV',
        uris = ['gs://{bucket_name}/raw/household_power_consumption.csv'],
        skip_leading_rows = 1
      );
      """
      bq_client.query(ext_sql).result()
      print("Created external table")

      mat_sql = f"""
      CREATE OR REPLACE TABLE `{project}.{dataset}.raw_household_power`
      AS
      SELECT
        PARSE_TIMESTAMP('%Y-%m-%d %H:%M:%S', datetime) AS datetime,
        SAFE_CAST(Global_active_power AS FLOAT64) AS Global_active_power,
        SAFE_CAST(Global_reactive_power AS FLOAT64) AS Global_reactive_power,
        SAFE_CAST(Voltage AS FLOAT64) AS Voltage,
        SAFE_CAST(Global_intensity AS FLOAT64) AS Global_intensity,
        SAFE_CAST(Sub_metering_1 AS FLOAT64) AS Sub_metering_1,
        SAFE_CAST(Sub_metering_2 AS FLOAT64) AS Sub_metering_2,
        SAFE_CAST(Sub_metering_3 AS FLOAT64) AS Sub_metering_3
      FROM `{project}.{dataset}.raw_household_power_ext`;
      """
      bq_client.query(mat_sql).result()

      result = bq_client.query(
          f"SELECT COUNT(*) AS total FROM `{project}.{dataset}.raw_household_power`"
      ).result()
      for row in result:
          print(f"Raw table: {row.total:,} rows")

  - id: dbt_transform
    type: io.kestra.plugin.scripts.python.Script
    description: Run dbt to build staging and mart models in BigQuery
    taskRunner:
      type: io.kestra.plugin.scripts.runner.docker.Docker
    containerImage: python:3.11-slim
    inputFiles:
      gcp-creds.json: "{{ secret('GCP_CREDS') }}"
      dbt_project.yml: |
        name: energy_transform
        version: "1.0.0"
        config-version: 2
        profile: energy_transform
        model-paths: ["models"]
        analysis-paths: ["analyses"]
        test-paths: ["tests"]
        seed-paths: ["seeds"]
        macro-paths: ["macros"]
        snapshot-paths: ["snapshots"]
        clean-targets: ["target", "dbt_packages"]

      profiles.yml: |
        energy_transform:
          target: prod
          outputs:
            prod:
              type: bigquery
              method: service-account
              project: {{ vars.gcp_project }}
              dataset: {{ vars.bq_dataset_prod }}
              location: US
              threads: 4
              keyfile: /tmp/gcp-creds.json

      packages.yml: |
        packages:
          - package: dbt-labs/dbt_utils
            version: [">=1.0.0", "<2.0.0"]

      models/staging/sources.yml: |
        version: 2
        sources:
          - name: energy_raw
            database: {{ vars.gcp_project }}
            schema: {{ vars.bq_dataset_raw }}
            tables:
              - name: raw_household_power

      models/staging/stg_household_power.sql: |
        {{ '{{' }} config(materialized='view') {{ '}}' }}

        with source as (
            select * from {{ '{{' }} source('energy_raw', 'raw_household_power') {{ '}}' }}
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
                date(datetime) as date,
                extract(hour from datetime) as hour,
                format_date('%A', date(datetime)) as day_name,
                extract(month from datetime) as month,
                extract(year from datetime) as year,
                case
                    when extract(dayofweek from datetime) in (1, 7) then true
                    else false
                end as weekend_flag,
                case
                    when extract(hour from datetime) >= 17 and extract(hour from datetime) < 21 then 'Peak'
                    when extract(hour from datetime) >= 7 and extract(hour from datetime) < 17 then 'Shoulder'
                    else 'Off-Peak'
                end as consumption_period,
                (Global_active_power * 1000.0 / 60.0)
                    - coalesce(Sub_metering_1, 0)
                    - coalesce(Sub_metering_2, 0)
                    - coalesce(Sub_metering_3, 0)
                as unmetered_consumption_wh
            from source
            where datetime is not null
        )
        select * from cleaned

      models/marts/fct_energy_consumption.sql: |
        {{ '{{' }} config(
            materialized='table',
            partition_by={"field": "date", "data_type": "date", "granularity": "month"},
            cluster_by=["consumption_period", "hour"]
        ) {{ '}}' }}

        select
            datetime, date, year, month, hour, day_name, weekend_flag, consumption_period,
            global_active_power, global_reactive_power, voltage, global_intensity,
            sub_metering_1, sub_metering_2, sub_metering_3, unmetered_consumption_wh,
            coalesce(sub_metering_1, 0) + coalesce(sub_metering_2, 0) + coalesce(sub_metering_3, 0) as total_sub_metering_wh,
            global_active_power * 1000.0 / 60.0 as active_energy_wh
        from {{ '{{' }} ref('stg_household_power') {{ '}}' }}

      models/marts/fct_daily_energy.sql: |
        {{ '{{' }} config(
            materialized='table',
            partition_by={"field": "date", "data_type": "date", "granularity": "month"},
            cluster_by=["year", "month"]
        ) {{ '}}' }}

        select
            date,
            min(year) as year,
            min(month) as month,
            min(day_name) as day_name,
            min(weekend_flag) as weekend_flag,
            round(sum(global_active_power), 2) as total_global_active_power,
            round(avg(global_active_power), 4) as avg_global_active_power,
            round(max(global_active_power), 4) as max_global_active_power,
            round(avg(voltage), 2) as avg_voltage,
            round(avg(global_intensity), 2) as avg_intensity,
            round(sum(coalesce(sub_metering_1, 0)), 2) as total_sub_metering_1,
            round(sum(coalesce(sub_metering_2, 0)), 2) as total_sub_metering_2,
            round(sum(coalesce(sub_metering_3, 0)), 2) as total_sub_metering_3,
            round(sum(coalesce(sub_metering_1, 0) + coalesce(sub_metering_2, 0) + coalesce(sub_metering_3, 0)), 2) as total_sub_metering_all,
            round(sum(global_active_power * 1000.0 / 60.0), 2) as total_active_energy_wh,
            round(sum(unmetered_consumption_wh), 2) as total_unmetered_wh,
            count(*) as measurement_count
        from {{ '{{' }} ref('stg_household_power') {{ '}}' }}
        group by date

      models/marts/fct_category_distribution.sql: |
        {{ '{{' }} config(
            materialized='table',
            cluster_by=["category_type", "category_value"]
        ) {{ '}}' }}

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
            from {{ '{{' }} ref('stg_household_power') {{ '}}' }}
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
            from {{ '{{' }} ref('stg_household_power') {{ '}}' }}
            group by weekend_flag
        ),
        by_sub_meter as (
            select
                category_type, category_value,
                count(*) as measurement_count,
                cast(null as float64) as total_active_power_kw,
                cast(null as float64) as avg_active_power_kw,
                round(sum(energy_wh), 2) as total_energy_wh,
                cast(null as float64) as avg_voltage,
                cast(null as float64) as avg_intensity
            from {{ '{{' }} ref('stg_household_power') {{ '}}' }}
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

    env:
      GOOGLE_APPLICATION_CREDENTIALS: /tmp/gcp-creds.json
    beforeCommands:
      - cp {{ workingDir }}/gcp-creds.json /tmp/gcp-creds.json
      - pip install -q dbt-core dbt-bigquery
      - cd {{ workingDir }} && dbt deps
    script: |
      import subprocess
      import sys
      import os

      os.chdir("{{ workingDir }}")
      result = subprocess.run(
          ["dbt", "run", "--profiles-dir", ".", "--project-dir", "."],
          capture_output=True, text=True
      )
      print(result.stdout)
      if result.returncode != 0:
          print(result.stderr, file=sys.stderr)
          sys.exit(result.returncode)

      # Run tests
      result = subprocess.run(
          ["dbt", "test", "--profiles-dir", ".", "--project-dir", "."],
          capture_output=True, text=True
      )
      print(result.stdout)
      if result.returncode != 0:
          print(result.stderr, file=sys.stderr)
          sys.exit(result.returncode)

      print("dbt run + test completed successfully!")

pluginDefaults:
  - type: io.kestra.plugin.gcp
    values:
      projectId: "{{ vars.gcp_project }}"
      serviceAccount: "{{ secret('GCP_CREDS') }}"
