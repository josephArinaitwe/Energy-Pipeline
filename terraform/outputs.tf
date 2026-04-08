output "gcs_bucket_name" {
  value = google_storage_bucket.energy_data_lake.name
}

output "bq_dataset_raw" {
  value = google_bigquery_dataset.energy_raw.dataset_id
}

output "bq_dataset_prod" {
  value = google_bigquery_dataset.energy_prod.dataset_id
}
