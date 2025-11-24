# kafka_to_parquet.py
import json
import os
import time
from kafka import KafkaConsumer
import pandas as pd
from pathlib import Path

TOPIC = "events"
BOOTSTRAP = "localhost:9092"
OUTPUT_DIR = Path("./output")
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=[BOOTSTRAP],
    auto_offset_reset='latest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

buffer = []
BATCH_SIZE = 100        # write every 100 messages (adjust smaller for demo)
FLUSH_INTERVAL = 5.0    # seconds - flush even if batch not full
last_flush = time.time()

print("Simple consumer started. Ctrl+C to stop.")
try:
    for msg in consumer:
        data = msg.value
        # Ensure event_time column exists
        if "timestamp" in data:
            try:
                data["event_time"] = pd.to_datetime(data["timestamp"], unit='s')
            except Exception:
                data["event_time"] = pd.NaT
        buffer.append(data)

        now = time.time()
        if len(buffer) >= BATCH_SIZE or (now - last_flush) >= FLUSH_INTERVAL:
            if buffer:
                df = pd.DataFrame(buffer)
                # write a parquet file with timestamp filename
                ts = int(now)
                out_file = OUTPUT_DIR / f"events_{ts}.parquet"
                df.to_parquet(out_file, index=False)    # requires pyarrow
                print(f"Wrote {len(buffer)} rows -> {out_file}")
                buffer = []
                last_flush = now
except KeyboardInterrupt:
    print("Stopping consumer, flushing remaining buffer...")
    if buffer:
        df = pd.DataFrame(buffer)
        ts = int(time.time())
        out_file = OUTPUT_DIR / f"events_{ts}.parquet"
        df.to_parquet(out_file, index=False)
        print(f"Wrote final {len(buffer)} rows -> {out_file}")
    consumer.close()
    print("Done.")
