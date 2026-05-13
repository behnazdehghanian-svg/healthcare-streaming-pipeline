provider "google" {
  project = var.project_id
  region  = var.region
}

# Pub/Sub topic
resource "google_pubsub_topic" "patient_data" {
  name = "patient-data"
}

# Pub/Sub subscription
resource "google_pubsub_subscription" "patient_sub" {
  name  = "patient-sub"
  topic = google_pubsub_topic.patient_data.name
}

# GCS bucket
resource "google_storage_bucket" "pipeline_bucket" {
  name     = var.bucket_name
  location = var.region
}

# BigQuery dataset
resource "google_bigquery_dataset" "healthcare_data" {
  dataset_id = "healthcare_data"
  location   = var.region
}

# BigQuery tables
resource "google_bigquery_table" "patient_events_raw" {
  dataset_id          = google_bigquery_dataset.healthcare_data.dataset_id
  table_id            = "patient_events_raw"
  deletion_protection = false
  schema              = file("schemas/patient_events.json")
}

resource "google_bigquery_table" "patient_events_masked" {
  dataset_id          = google_bigquery_dataset.healthcare_data.dataset_id
  table_id            = "patient_events_masked"
  deletion_protection = false
  schema              = file("schemas/patient_events.json")
}

resource "google_bigquery_table" "patient_events_transactional" {
  dataset_id          = google_bigquery_dataset.healthcare_data.dataset_id
  table_id            = "patient_events_transactional"
  deletion_protection = false
  schema              = file("schemas/patient_events.json")
}

