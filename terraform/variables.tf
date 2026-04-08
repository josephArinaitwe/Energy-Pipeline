variable "credentials" {
  description = "Path to GCP service account key file"
  default     = "../keys/my-cred.json"
}

variable "project" {
  description = "GCP Project ID"
  default     = "energy-pipeline"
}

variable "region" {
  description = "GCP region"
  default     = "us-central1"
}

variable "location" {
  description = "GCP location"
  default     = "US"
}

variable "gcs_bucket_name" {
  description = "GCS bucket for energy data lake"
  default     = "energy-data-lake-energy-pipeline"
}

variable "bq_dataset_raw" {
  description = "BigQuery dataset for raw data"
  default     = "energy_raw"
}

variable "bq_dataset_prod" {
  description = "BigQuery dataset for dbt transformed data"
  default     = "energy_prod"
}
