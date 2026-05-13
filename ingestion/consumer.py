import json
import os
import time
from google.cloud import pubsub_v1
from dotenv import load_dotenv

load_dotenv()

PROJECT = os.environ.get("GCP_PROJECT_ID")
subscriber = pubsub_v1.SubscriberClient()
SUB = f"projects/{PROJECT}/subscriptions/patient-sub"

def callback(message):
    data = json.loads(message.data.decode("utf-8"))
    print(f"Received: {data}")
    message.ack()

subscriber.subscribe(SUB, callback=callback)
print("Listening for messages...")

while True:
    time.sleep(60)