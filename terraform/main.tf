terraform {
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "7.15.0"
    }
  }
}

provider "google" {
  credentials = file(var.credentials)
  project     = var.project
  region      = var.region
}

resource "google_storage_bucket" "energy_data_lake" {
  name          = var.gcs_bucket_name
  location      = var.location
  force_destroy = true

  lifecycle_rule {
    condition {
      age = 30
    }
    action {
      type = "AbortIncompleteMultipartUpload"
    }
  }
}

resource "google_bigquery_dataset" "energy_raw" {
  dataset_id = var.bq_dataset_raw
  location   = var.location
}

resource "google_bigquery_dataset" "energy_prod" {
  dataset_id = var.bq_dataset_prod
  location   = var.location
}
