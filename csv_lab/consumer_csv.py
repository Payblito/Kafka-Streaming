import sys

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092"
GROUP_ID = sys.argv[1] if len(sys.argv) > 1 else "csv-consumer-group"
TOPIC = sys.argv[2] if len(sys.argv) > 2 else "transactions.csv.raw"

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
)

print(f"En écoute sur '{TOPIC}' (groupe '{GROUP_ID}')... Ctrl+C pour arrêter.")

last_id_global = None
last_id_by_partition = {}
count = 0
out_of_order_global = 0
out_of_order_partition = 0

try:
    for message in consumer:
        row = message.value.decode("utf-8")
        key = message.key.decode("utf-8") if message.key else None
        transaction_id = int(row.split(",")[0])

        global_ok = last_id_global is None or transaction_id > last_id_global
        last_in_partition = last_id_by_partition.get(message.partition)
        partition_ok = last_in_partition is None or transaction_id > last_in_partition

        last_id_global = transaction_id
        last_id_by_partition[message.partition] = transaction_id
        count += 1
        if not global_ok:
            out_of_order_global += 1
        if not partition_ok:
            out_of_order_partition += 1

        print(
            f"partition={message.partition} "
            f"offset={message.offset} "
            f"key={key} "
            f"row={row} "
            f"| global={'OK' if global_ok else 'HORS ORDRE'} "
            f"partition={'OK' if partition_ok else 'HORS ORDRE'}"
        )
except KeyboardInterrupt:
    print("Arrêt du consumer.")
finally:
    consumer.close()
    print(f"Messages lus : {count}")
    print(f"Partitions lues : {sorted(last_id_by_partition)}")
    print(f"Hors ordre (global) : {out_of_order_global}")
    print(f"Hors ordre (dans une partition) : {out_of_order_partition}")
