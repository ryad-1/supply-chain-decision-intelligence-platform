
import csv
import json
import time
import argparse

from datetime import datetime
from pathlib import Path


# ==================================================
# 1. CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[3]

SOURCE_FILE = (
    PROJECT_ROOT / "data" / "raw" / "olist_orders_dataset.csv"
)

OUTPUT_DIR = (
    PROJECT_ROOT / "data" / "landing" / "streaming"
)

EVENT_TYPES = {
    "ORDER_CREATED": (
        "order_purchase_timestamp", "created"
    ),
    "ORDER_APPROVED": (
        "order_approved_at", "approved"
    ),
    "ORDER_SHIPPED": (
        "order_delivered_carrier_date", "shipped"
    ),
    "ORDER_DELIVERED": (
        "order_delivered_customer_date", "delivered"
    )
}


# ==================================================
# 2. LECTURE DU DATASET
# ==================================================

def load_orders():

    with SOURCE_FILE.open(
        mode="r",
        encoding="utf-8",
        newline=""
    ) as file:

        reader = csv.DictReader(file)
        orders = list(reader)

    return orders


# ==================================================
# 3. NORMALISATION DES TIMESTAMPS
# ==================================================

def normalize_timestamp(value):

    if not value or not value.strip():
        return None

    return datetime.fromisoformat(value).isoformat()


# ==================================================
# 4. GENERATION DES EVENEMENTS
# ==================================================

def generate_events(orders):

    events = []

    for order in orders:

        for event_type, (column, status) in EVENT_TYPES.items():

            event_time = normalize_timestamp(order[column])

            if event_time is None:
                continue

            payload = {
                "order_status": status
            }

            if event_type == "ORDER_CREATED":

                payload["customer_id"] = order["customer_id"]

                payload["estimated_delivery_date"] = (
                    normalize_timestamp(
                        order["order_estimated_delivery_date"]
                    )
                )

            event = {
                "event_id": f"{order['order_id']}_{event_type}",
                "event_type": event_type,
                "event_time": event_time,
                "schema_version": 1,
                "source": "olist",
                "order_id": order["order_id"],
                "payload": payload
            }

            events.append(event)

    return events


# ==================================================
# 5. TRI CHRONOLOGIQUE
# ==================================================

def sort_events(events):

    event_priority = {
        "ORDER_CREATED": 0,
        "ORDER_APPROVED": 1,
        "ORDER_SHIPPED": 2,
        "ORDER_DELIVERED": 3
    }

    events.sort(
        key=lambda event: (
            event["event_time"],
            event_priority[event["event_type"]],
            event["order_id"]
        )
    )

    return events


# ==================================================
# 6. ECRITURE ATOMIQUE DES EVENEMENTS
# ==================================================

def write_event(event, sequence):

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True
    )

    filename = f"{sequence:09d}_{event['event_id']}"

    temp_path = OUTPUT_DIR / f"{filename}.tmp"

    final_path = OUTPUT_DIR / f"{filename}.json"

    # Protection contre les doublons et l'ecrasement
    if final_path.exists():

        with final_path.open(
            mode="r",
            encoding="utf-8"
        ) as file:

            existing_event = json.load(file)

        if existing_event == event:
            return final_path

        raise FileExistsError(
            f"Conflit de contenu : {final_path}"
        )

    # Ecriture dans un fichier temporaire
    with temp_path.open(
        mode="w",
        encoding="utf-8"
    ) as file:

        json.dump(
            event,
            file,
            ensure_ascii=False,
            indent=2
        )

    # Renommage vers le fichier definitif
    temp_path.replace(final_path)

    return final_path


# ==================================================
# 7. PARAMETRES DU GENERATEUR
# ==================================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Olist Event Replay Generator"
    )

    parser.add_argument(
        "--rate",
        type=float,
        default=10
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=100
    )

    parser.add_argument(
        "--start",
        type=int,
        default=0
    )

    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate doit etre positif")

    if args.limit <= 0:
        parser.error("--limit doit etre positif")

    if args.start < 0:
        parser.error("--start doit etre positif ou nul")

    return args


# ==================================================
# 8. REPLAY DES EVENEMENTS
# ==================================================

def replay_events(events, rate, limit, start):

    interval = 1 / rate

    selected_events = events[start:start + limit]

    total = len(selected_events)

    print(f"Evenements selectionnes : {total}")
    print(f"Debit cible : {rate} events/s")

    start_time = time.monotonic()

    for index, event in enumerate(
        selected_events,
        start=1
    ):

        sequence = start + index

        path = write_event(event, sequence)

        print(
            f"[{index}/{total}] "
            f"{event['event_type']} | "
            f"{path.name}"
        )

        if index < total:

            next_time = start_time + index * interval

            time.sleep(
                max(0, next_time - time.monotonic())
            )

    elapsed = time.monotonic() - start_time

    print("\nReplay termine.")
    print(f"Duree : {elapsed:.2f} secondes")


# ==================================================
# 9. POINT D'ENTREE DU PROGRAMME
# ==================================================

if __name__ == "__main__":

    args = parse_args()

    orders = load_orders()

    events = generate_events(orders)

    events = sort_events(events)

    print(f"Nombre de commandes : {len(orders)}")
    print(f"Nombre d'evenements : {len(events)}")

    replay_events(
        events=events,
        rate=args.rate,
        limit=args.limit,
        start=args.start
    )
