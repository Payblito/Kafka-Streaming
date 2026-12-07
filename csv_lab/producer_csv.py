import sys
import time
from pathlib import Path

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = sys.argv[1] if len(sys.argv) > 1 else "transactions.csv.raw"
CSV_FILE = Path(__file__).parent / "data" / "transactions.csv"
DELAY_SECONDS = 0.1

producer = KafkaProducer(bootstrap_servers=BOOTSTRAP_SERVERS)

print(f"Envoi vers le topic '{TOPIC}'...")

with open(CSV_FILE, "r", encoding="utf-8") as f:
    header = f.readline()
    for line in f:
        row = line.strip()
        if not row:
            continue
        user_id = row.split(",")[1]
        producer.send(
            TOPIC,
            key=user_id.encode("utf-8"),
            value=row.encode("utf-8"),
        )
        print(f"Envoyé : {row}")
        time.sleep(DELAY_SECONDS)

producer.flush()
producer.close()
print("Fin de l'envoi.")
