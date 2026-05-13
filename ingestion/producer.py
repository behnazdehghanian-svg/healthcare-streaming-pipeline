import json
import time
import random
import os
from faker import Faker
from google.cloud import pubsub_v1
from dotenv import load_dotenv

load_dotenv()

fake = Faker()
publisher = pubsub_v1.PublisherClient()
PROJECT = os.environ.get("GCP_PROJECT_ID")
TOPIC = f"projects/{PROJECT}/topics/patient-data"

def generate_patient():
    return {
        "patient_id": fake.uuid4()[:8],
        "name": fake.name(),
        "ssn": fake.ssn(),
        "diagnosis": random.choice(["Diabetes", "Hypertension", "Asthma"]),
        "treatment": random.choice(["Insulin", "Medication", "Inhaler"]),
        "amount": round(random.uniform(100, 5000), 2),
        "hospital": random.choice(["City Hospital", "Green Clinic"]),
        "timestamp": fake.iso8601()
    }

while True:
    patient = generate_patient()
    data = json.dumps(patient).encode("utf-8")
    publisher.publish(TOPIC, data)
    print(f"Sent: {patient}")
    time.sleep(1)