"""
Ingest UCI Household Electric Power Consumption dataset into GCS and BigQuery.

1. Downloads the ZIP from UCI ML Repository
2. Extracts and converts the semicolon-delimited TXT to clean CSV
3. Uploads raw CSV to GCS data lake
4. Creates a BigQuery raw table from the GCS CSV

Usage:
    python ingest.py \
        --bucket energy-data-lake-awesome-sylph-483909-f5 \
        --project awesome-sylph-483909-f5 \
        --dataset energy_raw
"""

import argparse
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


def download_and_extract() -> pd.DataFrame:
    """Download ZIP from UCI and parse the semicolon-delimited text file."""
    print("Downloading dataset from UCI...")
    response = requests.get(DATASET_URL, timeout=300)
    response.raise_for_status()
    print(f"Downloaded {len(response.content) / 1024 / 1024:.1f} MB")

    with zipfile.ZipFile(io.BytesIO(response.content)) as zf:
        txt_name = [n for n in zf.namelist() if n.endswith(".txt")][0]
        print(f"Extracting {txt_name}...")
        with zf.open(txt_name) as f:
            df = pd.read_csv(
                f,
                sep=";",
                na_values=["?"],
                low_memory=False,
            )

    print(f"Loaded {len(df):,} rows, {len(df.columns)} columns")
    return df


def clean_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Combine Date+Time into a datetime column and drop rows with all nulls."""
    df["datetime"] = pd.to_datetime(
        df["Date"] + " " + df["Time"], format="%d/%m/%Y %H:%M:%S", errors="coerce"
    )
    df = df.drop(columns=["Date", "Time"])
    # Drop rows where all measurement columns are null
    measurement_cols = [
        "Global_active_power",
        "Global_reactive_power",
        "Voltage",
        "Global_intensity",
        "Sub_metering_1",
        "Sub_metering_2",
        "Sub_metering_3",
    ]
    df = df.dropna(subset=measurement_cols, how="all")
    # Reorder columns
    cols = ["datetime"] + measurement_cols
    df = df[cols]
    print(f"Cleaned to {len(df):,} rows")
    return df


def upload_csv_to_gcs(df: pd.DataFrame, bucket_name: str) -> str:
    """Write DataFrame as CSV and upload to GCS."""
    blob_path = "raw/household_power_consumption.csv"
    with tempfile.NamedTemporaryFile(suffix=".csv", delete=False) as tmp:
        df.to_csv(tmp.name, index=False)
        file_size = os.path.getsize(tmp.name)
        print(f"CSV file size: {file_size / 1024 / 1024:.1f} MB")

        client = storage.Client()
        bucket = client.bucket(bucket_name)
        blob = bucket.blob(blob_path)
        blob.upload_from_filename(tmp.name, content_type="text/csv")
        os.unlink(tmp.name)

    gcs_uri = f"gs://{bucket_name}/{blob_path}"
    print(f"Uploaded to {gcs_uri}")
    return gcs_uri


def create_raw_bigquery_table(
    project: str, dataset: str, bucket_name: str
) -> None:
    """Create BigQuery raw table from GCS CSV."""
    client = bigquery.Client(project=project)
    table_id = f"{project}.{dataset}.raw_household_power"

    query = f"""
    CREATE OR REPLACE TABLE `{table_id}`
    (
        datetime TIMESTAMP,
        Global_active_power FLOAT64,
        Global_reactive_power FLOAT64,
        Voltage FLOAT64,
        Global_intensity FLOAT64,
        Sub_metering_1 FLOAT64,
        Sub_metering_2 FLOAT64,
        Sub_metering_3 FLOAT64
    )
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

    # First create external table
    ext_query = f"""
    CREATE OR REPLACE EXTERNAL TABLE `{project}.{dataset}.raw_household_power_ext`
    OPTIONS (
        format = 'CSV',
        uris = ['gs://{bucket_name}/raw/household_power_consumption.csv'],
        skip_leading_rows = 1
    );
    """

    print("Creating external table...")
    client.query(ext_query).result()
    print("Creating raw materialized table...")
    client.query(query).result()

    # Verify
    count_result = client.query(
        f"SELECT COUNT(*) AS total FROM `{table_id}`"
    ).result()
    for row in count_result:
        print(f"Raw table created with {row.total:,} rows")


def main():
    parser = argparse.ArgumentParser(
        description="Ingest household power consumption data"
    )
    parser.add_argument("--bucket", type=str, required=True)
    parser.add_argument("--project", type=str, required=True)
    parser.add_argument("--dataset", type=str, required=True)
    args = parser.parse_args()

    df = download_and_extract()
    df = clean_dataframe(df)
    upload_csv_to_gcs(df, args.bucket)
    create_raw_bigquery_table(args.project, args.dataset, args.bucket)
    print("Ingestion complete!")


if __name__ == "__main__":
    main()
