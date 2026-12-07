import json
import sys

from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
SOURCE_TOPIC = "transactions.json.raw"
TARGET_TOPIC = "transactions.json.filtered"
GROUP_ID = "router-json"
MIN_AMOUNT = float(sys.argv[1]) if len(sys.argv) > 1 else 400

consumer = KafkaConsumer(
    SOURCE_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
    value_deserializer=lambda value: json.loads(value.decode("utf-8")),
)
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda event: json.dumps(event).encode("utf-8"),
)

print(f"Routage '{SOURCE_TOPIC}' -> '{TARGET_TOPIC}' si amount >= {MIN_AMOUNT}... Ctrl+C pour arrêter.")

routed = 0
ignored = 0

try:
    for message in consumer:
        event = message.value
        if event["amount"] >= MIN_AMOUNT:
            producer.send(TARGET_TOPIC, key=message.key, value=event)
            print(f"ROUTÉ  : transaction_id={event['transaction_id']} amount={event['amount']}")
            routed += 1
        else:
            print(f"IGNORÉ : transaction_id={event['transaction_id']} amount={event['amount']}")
            ignored += 1
except KeyboardInterrupt:
    print("Arrêt du routeur.")
finally:
    producer.flush()
    producer.close()
    consumer.close()
    print(f"Routés : {routed} | Ignorés : {ignored}")
