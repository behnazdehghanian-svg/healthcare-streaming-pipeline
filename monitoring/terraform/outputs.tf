output "pubsub_topic" {
  value = google_pubsub_topic.patient_data.name
}

output "pubsub_subscription" {
  value = google_pubsub_subscription.patient_sub.name
}

output "bucket_name" {
  value = google_storage_bucket.pipeline_bucket.name
}

output "bigquery_dataset" {
  value = google_bigquery_dataset.healthcare_data.dataset_id
}