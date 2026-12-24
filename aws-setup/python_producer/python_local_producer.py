
import boto3
import pandas as pd
import json
import random
import time

from datetime import datetime, timezone
from pathlib import Path


# AWS configuration
STREAM_NAME = "aditya-restaurant-event-stream"
REGION = "us-east-1"

kinesis = boto3.client(
    "kinesis",
    region_name=REGION
)


# Load reference datasets
DATA_DIR = Path(__file__).parent / "data"

restaurants = pd.read_csv(DATA_DIR / "restaurants.csv")
customers = pd.read_csv(DATA_DIR / "customers.csv")
menu_items = pd.read_csv(DATA_DIR / "menu_items.csv")


# Group menu items by restaurant
restaurant_menus = {
    restaurant_id: group.to_dict("records")
    for restaurant_id, group in
    menu_items.groupby("restaurant_id")
}


def generate_order():

    restaurant = restaurants.sample(1).iloc[0]
    customer = customers.sample(1).iloc[0]

    restaurant_id = restaurant["restaurant_id"]
    customer_id = customer["customer_id"]

    available_items = restaurant_menus[restaurant_id]

    selected_items = random.sample(
        available_items,
        k=random.randint(1, min(5, len(available_items)))
    )

    items = []
    total_amount = 0.0

    for item in selected_items:

        quantity = random.randint(1, 3)
        unit_price = float(item["price"])
        subtotal = round(quantity * unit_price, 2)

        items.append({
            "item_id": item["item_id"],
            "name": item["name"],
            "category": item["category"],
            "quantity": quantity,
            "unit_price": unit_price,
            "subtotal": subtotal
        })

        total_amount += subtotal

    now = datetime.now(timezone.utc)
    timestamp = now.isoformat().replace("+00:00", "Z")

    order = {
        "order_id": (
            f"ORD-{now.strftime('%Y%m%d')}-"
            f"{random.randint(100000, 999999)}"
        ),
        "timestamp": timestamp,
        "restaurant_id": restaurant_id,
        "customer_id": customer_id,

        "order_type": random.choice([
            "dine_in",
            "takeaway",
            "delivery"
        ]),

        "items": items,
        "total_amount": round(total_amount, 2),

        "payment_method": random.choice([
            "cash",
            "card",
            "wallet"
        ]),

        "order_status": random.choice([
            "pending",
            "confirmed",
            "preparing",
            "ready",
            "delivered"
        ]),

        "created_at": timestamp
    }

    return order


def stream_to_kinesis(interval_seconds=3):

    count = 0

    print(f"Streaming orders to {STREAM_NAME}")
    print("Press Ctrl+C to stop.\n")

    try:

        while True:

            order = generate_order()

            response = kinesis.put_record(
                StreamName=STREAM_NAME,
                Data=json.dumps(order).encode("utf-8"),
                PartitionKey=order["restaurant_id"]
            )

            count += 1

            print(
                f"[{count}] "
                f"{order['order_id']} | "
                f"{order['restaurant_id']} | "
                f"AED {order['total_amount']}"
            )

            print(f"Shard: {response['ShardId']}")
            print(json.dumps(order, indent=2))

            time.sleep(interval_seconds)

    except KeyboardInterrupt:

        print("\nStreaming stopped.")
        print(f"Total orders published: {count}")


if __name__ == "__main__":
    stream_to_kinesis(interval_seconds=3)
