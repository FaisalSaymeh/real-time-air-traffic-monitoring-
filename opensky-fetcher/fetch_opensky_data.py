import requests
import time
import json
from datetime import datetime
from confluent_kafka import Producer

print("🛫 OpenSky Fetcher with Kafka Producer started!")

OPENSKY_API_URL = "https://opensky-network.org/api/states/all"
KAFKA_BROKER = "kafka:9092"
TOPIC = "raw-aircraft-data"

producer = Producer({'bootstrap.servers': KAFKA_BROKER})

def delivery_report(err, msg):
    if err is not None:
        print(f"❌ Delivery failed: {err}")
    else:
        print(f"✅ Delivered to {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}")

def fetch_data():
    try:
        response = requests.get(OPENSKY_API_URL, timeout=10)
        if response.status_code == 200:
            data = response.json()
            states = data.get('states', [])
            print(f"[{datetime.utcnow()}] Aircraft count: {len(states)}")

            current_time = int(time.time())  # epoch seconds
            for aircraft in states:
                enriched_aircraft = {
                    "timestamp": current_time,
                    "data": aircraft  # original array from OpenSky
                }
                payload = json.dumps(enriched_aircraft)
                try:
                    producer.produce(TOPIC, value=payload, callback=delivery_report)
                except Exception as e:
                    print(f"❌ Kafka Produce Error: {e}")

            try:
                producer.flush()
                print(f"📤 Sent {len(states)} records to Kafka")
            except Exception as e:
                print(f"❌ Flush error: {e}")
        else:
            print(f"Error fetching data: {response.status_code}")
    except Exception as e:
        print(f"Exception: {e}")

if __name__ == "__main__":
    while True:
        fetch_data()
        time.sleep(5)
