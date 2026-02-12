import os
import json
import time
from google.cloud import pubsub_v1

PROJECT = "milestone-1-485721"
TOPIC_ID = "smartmeter_input"

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(PROJECT, TOPIC_ID)

# Example dummy data
data_list = [
    {"ID": 1, "pressure_kpa": 101.3, "temperature_c": 25},
    {"ID": 2, "pressure_kpa": 99.5, "temperature_c": 30},
    {"ID": 3, "pressure_kpa": None, "temperature_c": 20},  
]

for record in data_list:
    publisher.publish(topic_path, json.dumps(record).encode("utf-8"))
    print(f"Sent record {record['ID']}")
    time.sleep(1)  # simulate streaming
