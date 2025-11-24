# producer/producer.py
import json
import time
import random
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

topic = 'events'
users = ['alice','bob','charlie','david','eve']
pages = ['home','products','checkout','search','profile']

def gen_event():
    return {
        "user": random.choice(users),
        "page": random.choice(pages),
        "duration": round(random.uniform(0.5, 30.0), 2),
        "timestamp": int(time.time())
    }

if __name__ == "__main__":
    print("Producing events. Ctrl+C to stop.")
    try:
        while True:
            e = gen_event()
            producer.send(topic, e)
            print("Sent:", e)
            time.sleep(0.7)  # ~1.4 events/sec
    except KeyboardInterrupt:
        pass
    producer.flush()
