import csv
import json
from datetime import datetime
from pathlib import Path

CSV_FILE = Path(__file__).parent.parent / "csv_lab" / "data" / "transactions.csv"
JSON_FILE = Path(__file__).parent / "data" / "transactions.jsonl"


def row_to_event(row):
    return {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": float(row["amount"]),
        "timestamp": datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S").isoformat(),
    }


if __name__ == "__main__":
    JSON_FILE.parent.mkdir(exist_ok=True)
    count = 0

    with open(CSV_FILE, "r", encoding="utf-8", newline="") as f_in, open(JSON_FILE, "w", encoding="utf-8") as f_out:
        for row in csv.DictReader(f_in):
            event = row_to_event(row)
            f_out.write(json.dumps(event) + "\n")
            if count < 3:
                print(f"CSV  : {row}")
                print(f"JSON : {json.dumps(event)}")
            count += 1

    print(f"{count} lignes converties dans {JSON_FILE}")
