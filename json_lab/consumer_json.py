import json
import sys

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092"
GROUP_ID = sys.argv[1] if len(sys.argv) > 1 else "json-consumer-group"
TOPIC = sys.argv[2] if len(sys.argv) > 2 else "transactions.json.raw"
KNOWN_FIELDS = {"transaction_id", "user_id", "amount", "timestamp", "schema_version"}

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

print(f"En écoute sur '{TOPIC}' (groupe '{GROUP_ID}')... Ctrl+C pour arrêter.")

try:
    for message in consumer:
        event = message.value
        version = event.get("schema_version", 1)
        timestamp = event.get("timestamp", "ABSENT")
        new_fields = {name: value for name, value in event.items() if name not in KNOWN_FIELDS}
        print(
            f"v{version} "
            f"partition={message.partition} "
            f"offset={message.offset} "
            f"transaction_id={event['transaction_id']} "
            f"user_id={event['user_id']} "
            f"amount={event['amount']:.2f} "
            f"timestamp={timestamp} "
            f"nouveaux_champs={new_fields}"
        )
except KeyboardInterrupt:
    print("Arrêt du consumer.")
finally:
    consumer.close()
