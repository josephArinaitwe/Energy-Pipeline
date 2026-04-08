# Household Energy Consumption Analytics Pipeline

An end-to-end batch data pipeline that ingests household electricity consumption data into a cloud data lake, transforms it with dbt into analytics-ready models in BigQuery, and powers a Looker Studio dashboard revealing energy usage patterns.

## Problem Description

Raw smart-meter power consumption data is difficult to use directly for analytics because it is **high-frequency** (~2 million minute-level readings), **large-volume**, and **not modeled for reporting**. Analysts need aggregated, categorized, and time-enriched data to answer questions like:

- *How does energy consumption vary across Peak, Shoulder, and Off-Peak hours?*
- *What are the daily/monthly consumption trends over 4 years?*
- *How is energy distributed across kitchen, laundry, climate, and unmetered loads?*
- *Does weekend usage differ from weekday usage?*

This project solves this by building a **batch data pipeline** that:
1. Ingests the raw UCI dataset into a **GCS data lake**
2. Loads raw data into **BigQuery** (raw layer)
3. Transforms data with **dbt** into staging and mart layers (clean, categorized, aggregated)
4. Powers a **Looker Studio dashboard** with pre-computed metrics

## Architecture

```
┌───────────────┐     ┌───────────────┐     ┌───────────────┐     ┌───────────────┐     ┌───────────────┐
│  UCI Dataset  │────▶│  GCS Bucket   │────▶│  BigQuery     │────▶│  dbt Models   │────▶│ Looker Studio │
│  (ZIP/CSV)    │     │  (Data Lake)  │     │  (Raw Layer)  │     │  (Stg + Mart) │     │  Dashboard    │
└───────────────┘     └───────────────┘     └───────────────┘     └───────────────┘     └───────────────┘
                                │                                          │
                                └──────────── Kestra Orchestration ────────┘

Infrastructure provisioned with Terraform (IaC)
```

## Technologies

| Component              | Technology                 |
|------------------------|----------------------------|
| Cloud                  | Google Cloud Platform (GCP)|
| Infrastructure as Code | Terraform                  |
| Data Lake              | Google Cloud Storage (GCS) |
| Workflow Orchestration | Kestra                     |
| Data Warehouse         | BigQuery                   |
| Transformations        | dbt (dbt-bigquery)         |
| Dashboard              | Looker Studio              |

## Dataset

**Individual Household Electric Power Consumption** — UCI Machine Learning Repository

- **Source**: https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption
- **Size**: ~2,075,259 rows (minute-level readings)
- **Period**: December 2006 – November 2010 (47 months)
- **Location**: Sceaux, France (7km from Paris)
- **License**: CC BY 4.0

| Column | Description |
|--------|-------------|
| Date | Date (dd/mm/yyyy) |
| Time | Time (hh:mm:ss) |
| Global_active_power | Household active power (kilowatt) |
| Global_reactive_power | Household reactive power (kilowatt) |
| Voltage | Minute-averaged voltage (volt) |
| Global_intensity | Current intensity (ampere) |
| Sub_metering_1 | Kitchen: dishwasher, oven, microwave (watt-hour) |
| Sub_metering_2 | Laundry: washer, dryer, fridge, light (watt-hour) |
| Sub_metering_3 | Climate: water heater, air conditioner (watt-hour) |

## Data Model

### Raw Layer (`energy_raw.raw_household_power`)
Raw source data as ingested — timestamp + 7 measurement columns.

### Staging Layer (`energy_prod.stg_household_power`)
Cleaned and enriched view:
- Type-cast all columns
- Add derived fields: `date`, `hour`, `day_name`, `month`, `year`
- Add `weekend_flag` (Saturday/Sunday)
- Add `consumption_period`: **Peak** (17:00–21:00), **Shoulder** (07:00–17:00), **Off-Peak** (21:00–07:00)
- Calculate `unmetered_consumption_wh` (active energy not captured by sub-meters)

### Mart Layer

| Table | Description | Partitioning | Clustering |
|-------|-------------|-------------|------------|
| `fct_energy_consumption` | Minute-level metrics with all derived fields | By `date` (monthly) | `consumption_period`, `hour` |
| `fct_daily_energy` | Daily aggregates: totals, averages, max | By `date` (monthly) | `year`, `month` |
| `fct_category_distribution` | Pre-aggregated by consumption period, day type, sub-meter channel | — | `category_type`, `category_value` |

### Partitioning & Clustering Rationale

**Partitioning by date (monthly granularity)**:
- Dashboard queries always filter by date range (e.g., "2009 data", "last 6 months")
- Monthly partitions reduce the ~2M rows scanned to only relevant months
- Estimated cost reduction: 75-90% for typical date-filtered queries

**Clustering choices**:
- `fct_energy_consumption`: Clustered by `consumption_period` + `hour` because the dashboard groups/filters by time-of-day category and hour for pattern analysis
- `fct_daily_energy`: Clustered by `year` + `month` for efficient time-series aggregation
- `fct_category_distribution`: Clustered by `category_type` + `category_value` for fast categorical lookups

## Project Structure

```
energy-pipeline/
├── README.md
├── requirements.txt
├── Makefile
├── terraform/
│   ├── main.tf                                 # GCS bucket + 2 BQ datasets
│   ├── variables.tf
│   └── outputs.tf
├── scripts/
│   └── ingest.py                               # Download → clean → GCS → raw BQ table
├── kestra/
│   ├── docker-compose.yml                      # Kestra server
│   └── flows/
│       └── energy_pipeline.yaml                # 2-task DAG (ingest + dbt)
└── dbt/
    ├── dbt_project.yml
    ├── profiles.yml
    ├── packages.yml
    └── models/
        ├── staging/
        │   ├── sources.yml                     # Raw source definition
        │   ├── schema.yml                      # Staging tests
        │   └── stg_household_power.sql         # Staging view
        └── marts/
            ├── schema.yml                      # Mart tests
            ├── fct_energy_consumption.sql      # Minute-level facts
            ├── fct_daily_energy.sql            # Daily aggregates
            └── fct_category_distribution.sql   # Category breakdowns
```

## Prerequisites

1. **GCP Account** with billing enabled
2. **Service Account** with roles: `Storage Admin`, `BigQuery Admin`
3. **Service Account Key** (JSON) saved as `keys/my-cred.json`
4. **Terraform** installed
5. **Docker** and **Docker Compose** (for Kestra)
6. **Python 3.11+** with pip

## Setup & Reproduction

### Step 1: Clone and Configure

```bash
cd energy-pipeline

# Place your GCP service account key
mkdir -p keys
cp /path/to/your/service-account-key.json keys/my-cred.json

# Install Python dependencies
pip install -r requirements.txt
```

Update `terraform/variables.tf` with your GCP project ID and bucket name.
Update `dbt/profiles.yml` with your GCP project ID and keyfile path.

### Step 2: Provision Infrastructure with Terraform

```bash
cd terraform
terraform init
terraform plan
terraform apply
cd ..
```

This creates:
- GCS bucket: `energy-data-lake-<your-project-id>`
- BigQuery datasets: `energy_raw` and `energy_prod`

### Step 3: Run the Pipeline

#### Option A: Kestra (Recommended — Full Orchestration)

```bash
# Start Kestra
cd kestra
docker compose up -d
cd ..
```

1. Open Kestra UI at **http://localhost:8080**
2. Go to **Secrets** → add `GCP_CREDS` with your service account JSON content
3. Upload the flow from `kestra/flows/energy_pipeline.yaml`
4. Click **Execute** — no inputs needed

The flow runs 2 tasks sequentially:
1. **ingest_to_gcs_and_bigquery** — Downloads UCI ZIP → cleans → uploads CSV to GCS → creates raw BQ table
2. **dbt_transform** — Installs dbt, runs all models (staging + 3 marts), runs tests

#### Option B: Standalone (Manual)

```bash
export GOOGLE_APPLICATION_CREDENTIALS="keys/my-cred.json"

# 1. Ingest raw data
make ingest

# 2. Run dbt transformations
make dbt-run

# 3. Run dbt tests
make dbt-test

# Or all at once:
make pipeline
```

### Step 4: Build the Dashboard

1. Open [Looker Studio](https://lookerstudio.google.com/)
2. Click **Create** → **Data Source** → **BigQuery**
3. Connect to your project → `energy_prod` dataset

#### Tile 1: Energy Distribution by Consumption Period (Pie/Bar Chart)
- **Data source**: `fct_category_distribution`
- **Filter**: `category_type` = `consumption_period`
- **Dimension**: `category_value` (Peak / Shoulder / Off-Peak)
- **Metric**: `total_energy_wh`
- **Title**: "Energy Consumption by Time-of-Day Period"

#### Tile 2: Daily Energy Consumption Over Time (Time Series)
- **Data source**: `fct_daily_energy`
- **Dimension**: `date`
- **Metric**: `total_active_energy_wh`
- **Title**: "Daily Household Energy Consumption (2006–2010)"

#### Bonus Tiles (optional):
- **Sub-meter breakdown**: Use `fct_category_distribution` where `category_type = 'sub_meter_channel'` → Stacked bar showing Kitchen vs Laundry vs Climate vs Unmetered
- **Weekday vs Weekend**: Use `fct_category_distribution` where `category_type = 'day_type'` → Comparison bar chart

## dbt Lineage

```
raw_household_power (source)
    └── stg_household_power (staging view)
            ├── fct_energy_consumption (minute-level facts)
            ├── fct_daily_energy (daily aggregates)
            └── fct_category_distribution (categorical breakdowns)
```

## Cleanup

```bash
# Destroy cloud infrastructure
cd terraform
terraform destroy
cd ..

# Stop Kestra
cd kestra
docker compose down -v
cd ..
```