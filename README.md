# Healthcare Streaming Pipeline

Real-time GCP pipeline that ingests, masks, and routes sensitive patient data based on role-based access control.

## Architecture
Producer → Pub/Sub → Dataflow → GCS (raw backup) → BQ 
## Tech Stack
- Python 3.11 · Apache Beam · GCP Pub/Sub · Dataflow · BigQuery · Terraform

## Setup
```bash
conda create -n healthcare python=3.11 && conda activate healthcare
pip install google-cloud-pubsub faker apache-beam[gcp]
gcloud auth login && gcloud config set project healthcare-pipeline-495713
cd monitoring/terraform && terraform init && terraform apply
```

## Run
```bash
python ingestion/producer.py       # Terminal 1
python transformation/pipeline.py  # Terminal 2
```

## Monitoring
- Budget alert 
- Pipeline failure alert (Pub/Sub backlog > 5 min)
- Unmasked data leak detection
- Cloud Audit Logs