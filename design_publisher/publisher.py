from google.cloud import pubsub_v1
import glob
import json
import os
import random
import numpy as np
import time

# Auth: find service account key in current folder 
files = glob.glob("*.json")
if not files:
    raise FileNotFoundError("No service account .json key found in this folder.")
if len(files) > 1:
    raise RuntimeError(f"Multiple .json keys found: {files}. Keep only ONE key in this folder.")

os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

# Pub/Sub config 
project_id = "project-22d45b0d-1857-45b7-b34"
topic_name = "ms4design"  # <- single topic for the design pipeline

publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_name)
print("Publishing to:", topic_path)

# Device profiles
DEVICE_PROFILES = {
    "boston": {"temp": (51.3, 17.7), "humd": (77.4, 18.7)},
    "denver": {"temp": (49.5, 19.3), "humd": (33.0, 13.9)},
    "losang": {"temp": (63.9, 11.7), "humd": (62.8, 21.8)},
}
profile_names = list(DEVICE_PROFILES.keys())

record_id = 1

while True:
    profile_name = random.choice(profile_names)
    profile = DEVICE_PROFILES[profile_name]

    # Generated values:
    # temperature: Celsius (as required for C->F conversion later)
    temp_c = max(0, float(np.random.normal(profile["temp"][0], profile["temp"][1])))
    # humidity: percentage
    humd = max(0, min(float(np.random.normal(profile["humd"][0], profile["humd"][1])), 100))
    # pressure: kPa (realistic range around atmospheric pressure)
    pres_kpa = max(80.0, float(np.random.normal(101.0, 3.0)))

    msg = {
        "ID": record_id,
        "time": int(time.time()),
        "profile_name": profile_name,
        "temperature": temp_c,   # Celsius
        "humidity": humd,        # %
        "pressure": pres_kpa     # kPa
    }
    record_id += 1

    # Randomly eliminate some measurements (simulate missing fields)
    if random.randrange(0, 10) < 1:
        msg["temperature"] = None
    if random.randrange(0, 10) < 1:
        msg["humidity"] = None
    if random.randrange(0, 10) < 1:
        msg["pressure"] = None

    record_value = json.dumps(msg).encode("utf-8")

    try:
        # IMPORTANT: stage attribute is required for filtered subscriptions
        publisher.publish(topic_path, record_value, stage="raw").result()
        print("Published:", msg)
    except Exception as e:
        print("Failed to publish:", e)

    time.sleep(0.5)