import os
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions
from datetime import datetime
from dotenv import load_dotenv
import json

load_dotenv()

PROJECT = os.environ.get("GCP_PROJECT_ID")
BUCKET = f"gs://{os.environ.get('GCP_BUCKET_NAME')}"
DATASET = os.environ.get("GCP_DATASET")
SUBSCRIPTION = f"projects/{PROJECT}/subscriptions/patient-sub"
DATE = datetime.now().strftime("%Y/%m/%d")

with open("mapping_access_policy.json") as f:
    RULES = json.load(f)

def mask_ssn(ssn):
    return "***-**-" + ssn[-4:]

def mask_name(name):
    parts = name.split()
    return " ".join([p[0] + "***" for p in parts])

def apply_rules(record, role):
    data = json.loads(record)
    rules = RULES[role]
    for field, action in rules.items():
        if action == "hide":
            if field == "amount":
                data[field] = None
            else:
                data[field] = "***"
        elif action == "mask":
            if field == "ssn":
                data[field] = mask_ssn(data[field])
            elif field == "name":
                data[field] = mask_name(data[field])
    return data

def run():
    options = PipelineOptions(
        streaming=True,
        project=PROJECT,
        temp_location=f"{BUCKET}/temp",
        region="us-central1"
    )

    with beam.Pipeline(options=options) as p:
        messages = (
            p
            | "Read from PubSub" >> beam.io.ReadFromPubSub(subscription=SUBSCRIPTION)
            | "Decode" >> beam.Map(lambda x: x.decode("utf-8"))
        )

        (
            messages
            | "Window" >> beam.WindowInto(beam.transforms.window.FixedWindows(60))
            | "Write Raw Backup" >> beam.io.WriteToText(
                f"{BUCKET}/raw_backup/{DATE}/patient_events"
            )
        )

        (
            messages
            | "To Raw" >> beam.Map(lambda x: apply_rules(x, "raw"))
            | "Write Raw" >> beam.io.WriteToBigQuery(
                f"{PROJECT}:{DATASET}.patient_events_raw",
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND
            )
        )

        (
            messages
            | "To Masked" >> beam.Map(lambda x: apply_rules(x, "masked"))
            | "Write Masked" >> beam.io.WriteToBigQuery(
                f"{PROJECT}:{DATASET}.patient_events_masked",
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND
            )
        )

        (
            messages
            | "To Transactional" >> beam.Map(lambda x: apply_rules(x, "transactional"))
            | "Write Transactional" >> beam.io.WriteToBigQuery(
                f"{PROJECT}:{DATASET}.patient_events_transactional",
                write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND
            )
        )

if __name__ == "__main__":
    run()