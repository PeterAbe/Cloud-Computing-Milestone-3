import os
import json
from google.cloud import pubsub_v1

PROJECT = "milestone-1-485721"
SUBSCRIPTION_ID = "smartmeter_output-sub"  # create a subscription in GCP

subscriber = pubsub_v1.SubscriberClient()
subscription_path = subscriber.subscription_path(PROJECT, SUBSCRIPTION_ID)

def callback(message):
    print(f"Received: {json.loads(message.data)}")
    message.ack()

streaming_pull_future = subscriber.subscribe(subscription_path, callback=callback)
print("Listening...")

with subscriber:
    streaming_pull_future.result()
