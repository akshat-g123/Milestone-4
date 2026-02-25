from google.cloud import pubsub_v1
import glob
import json
import os
import time

# ---- Credentials: auto-find JSON key in current folder ----
files = glob.glob("*.json")
if not files:
    raise FileNotFoundError("No service account .json key found in this folder.")
if len(files) > 1:
    raise RuntimeError(f"Multiple .json keys found: {files}. Keep only ONE key in this folder.")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"] = files[0]

# ---- Config from env ----
project_id = os.environ["GCP_PROJECT"]
topic_name = os.environ.get("TOPIC_NAME", "ms4design")
subscription_id = os.environ.get("SUBSCRIPTION_ID", "ms4-filter-sub")

publisher = pubsub_v1.PublisherClient()
subscriber = pubsub_v1.SubscriberClient()

topic_path = publisher.topic_path(project_id, topic_name)
sub_path = subscriber.subscription_path(project_id, subscription_id)

print("FilterReading started")
print("Topic:", topic_path)
print("Subscription:", sub_path)

def callback(message: pubsub_v1.subscriber.message.Message) -> None:
    try:
        data = json.loads(message.data.decode("utf-8"))

        # Drop if any required measurement is missing
        if data.get("temperature") is None or data.get("humidity") is None or data.get("pressure") is None:
            print("Dropped (missing field):", data)
            message.ack()
            return

        out_bytes = json.dumps(data).encode("utf-8")

        # Publish to SAME topic with stage="filtered"
        publisher.publish(topic_path, out_bytes, stage="filtered").result()
        print("Forwarded (filtered):", data)

        message.ack()

    except Exception as e:
        # Don't ack on unexpected errors (so message can be retried)
        print("ERROR processing message:", e)
        message.nack()

streaming_pull_future = subscriber.subscribe(sub_path, callback=callback)
print("Listening...")

try:
    streaming_pull_future.result()
except KeyboardInterrupt:
    streaming_pull_future.cancel()
    print("Stopped.")
