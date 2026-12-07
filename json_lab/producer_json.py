import json
import sys
import time
from pathlib import Path

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions.json.raw"
JSON_FILE = Path(__file__).parent / "data" / "transactions.jsonl"
DELAY_SECONDS = 0.1
SCHEMA_VERSION = int(sys.argv[1]) if len(sys.argv) > 1 else 1

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda key: str(key).encode("utf-8"),
    value_serializer=lambda event: json.dumps(event).encode("utf-8"),
)

print(f"Envoi de '{JSON_FILE.name}' vers le topic '{TOPIC}' (schéma v{SCHEMA_VERSION})...")

with open(JSON_FILE, "r", encoding="utf-8") as f:
    for line in f:
        event = json.loads(line)
        if SCHEMA_VERSION >= 2:
            event["schema_version"] = SCHEMA_VERSION
            event["currency"] = "EUR"
        if SCHEMA_VERSION >= 3:
            del event["timestamp"]
        producer.send(TOPIC, key=event["user_id"], value=event)
        print(f"Envoyé : {event}")
        time.sleep(DELAY_SECONDS)

producer.flush()
producer.close()
print("Fin de l'envoi.")
