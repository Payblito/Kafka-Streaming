import json
import sys

from kafka import KafkaConsumer, TopicPartition

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions.json.raw"
TRANSACTION_ID = int(sys.argv[1]) if len(sys.argv) > 1 else None

consumer = KafkaConsumer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    enable_auto_commit=False,
    consumer_timeout_ms=3000,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)

partitions = [TopicPartition(TOPIC, p) for p in consumer.partitions_for_topic(TOPIC)]
consumer.assign(partitions)
consumer.seek_to_beginning()

print(f"Relecture complète de '{TOPIC}'...")

total = 0
found = 0

for message in consumer:
    total += 1
    event = message.value
    if TRANSACTION_ID is not None and event["transaction_id"] != TRANSACTION_ID:
        continue
    print(f"partition={message.partition} offset={message.offset} event={event}")
    found += 1

consumer.close()
print(f"Messages relus : {total} | Affichés : {found}")
