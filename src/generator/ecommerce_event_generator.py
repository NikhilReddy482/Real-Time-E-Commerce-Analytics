from __future__ import annotations

import json
import os
import random
import time
import uuid
from datetime import UTC, datetime
from decimal import Decimal

from faker import Faker
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from src.utils.event_contracts import CATEGORIES, CITIES, CUSTOMER_SEGMENTS, TOPICS


fake = Faker("en_IN")


PRODUCTS = [
    # Electronics (12 products)
    {"product_id": "E1001", "name": "Wireless Earbuds",          "category": "electronics", "base_price": 2499},
    {"product_id": "E1002", "name": "Smart Watch",               "category": "electronics", "base_price": 5999},
    {"product_id": "E1003", "name": "Bluetooth Speaker",         "category": "electronics", "base_price": 3499},
    {"product_id": "E1004", "name": "USB-C Fast Charger",        "category": "electronics", "base_price": 999},
    {"product_id": "E1005", "name": "Laptop Stand",              "category": "electronics", "base_price": 1799},
    {"product_id": "E1006", "name": "Mechanical Keyboard",       "category": "electronics", "base_price": 4299},
    {"product_id": "E1007", "name": "Webcam HD 1080p",           "category": "electronics", "base_price": 2799},
    {"product_id": "E1008", "name": "Noise Cancelling Headphones","category": "electronics", "base_price": 7999},
    {"product_id": "E1009", "name": "Power Bank 20000mAh",       "category": "electronics", "base_price": 1999},
    {"product_id": "E1010", "name": "Smart LED Bulb Pack",       "category": "electronics", "base_price": 1299},
    {"product_id": "E1011", "name": "Tablet Stand Adjustable",   "category": "electronics", "base_price": 899},
    {"product_id": "E1012", "name": "Gaming Mouse",              "category": "electronics", "base_price": 3299},

    # Fashion (10 products)
    {"product_id": "F2001", "name": "Cotton Kurta",              "category": "fashion", "base_price": 999},
    {"product_id": "F2002", "name": "Slim Fit Jeans",            "category": "fashion", "base_price": 1799},
    {"product_id": "F2003", "name": "Cotton T-Shirt",            "category": "fashion", "base_price": 799},
    {"product_id": "F2004", "name": "Formal Shirt",              "category": "fashion", "base_price": 1299},
    {"product_id": "F2005", "name": "Leather Wallet",            "category": "fashion", "base_price": 1199},
    {"product_id": "F2006", "name": "Sports Backpack",           "category": "fashion", "base_price": 1699},
    {"product_id": "F2007", "name": "Sunglasses UV400",          "category": "fashion", "base_price": 1499},
    {"product_id": "F2008", "name": "Canvas Sneakers",           "category": "fashion", "base_price": 2299},
    {"product_id": "F2009", "name": "Silk Saree",                "category": "fashion", "base_price": 4999},
    {"product_id": "F2010", "name": "Woollen Sweater",           "category": "fashion", "base_price": 1899},

    # Home (10 products)
    {"product_id": "H3001", "name": "Mixer Grinder 750W",        "category": "home", "base_price": 2999},
    {"product_id": "H3002", "name": "Pressure Cooker 5L",        "category": "home", "base_price": 1899},
    {"product_id": "H3003", "name": "Non-Stick Cookware Set",    "category": "home", "base_price": 3499},
    {"product_id": "H3004", "name": "Air Fryer 4L",              "category": "home", "base_price": 5999},
    {"product_id": "H3005", "name": "Steel Water Bottle 1L",     "category": "home", "base_price": 599},
    {"product_id": "H3006", "name": "Electric Kettle 1.5L",      "category": "home", "base_price": 1299},
    {"product_id": "H3007", "name": "Room Freshener Set",        "category": "home", "base_price": 499},
    {"product_id": "H3008", "name": "Microfibre Towel Set",      "category": "home", "base_price": 899},
    {"product_id": "H3009", "name": "Bedsheet King Size",        "category": "home", "base_price": 1599},
    {"product_id": "H3010", "name": "Vacuum Cleaner",            "category": "home", "base_price": 6999},

    # Grocery (8 products)
    {"product_id": "G4001", "name": "Basmati Rice 5kg",          "category": "grocery", "base_price": 699},
    {"product_id": "G4002", "name": "Toor Dal 2kg",              "category": "grocery", "base_price": 349},
    {"product_id": "G4003", "name": "Cold Pressed Coconut Oil",  "category": "grocery", "base_price": 599},
    {"product_id": "G4004", "name": "Organic Honey 500g",        "category": "grocery", "base_price": 449},
    {"product_id": "G4005", "name": "Mixed Dry Fruits 500g",     "category": "grocery", "base_price": 899},
    {"product_id": "G4006", "name": "Green Tea 100 bags",        "category": "grocery", "base_price": 299},
    {"product_id": "G4007", "name": "Multigrain Atta 10kg",      "category": "grocery", "base_price": 799},
    {"product_id": "G4008", "name": "Ghee 1kg",                  "category": "grocery", "base_price": 699},

    # Beauty (8 products)
    {"product_id": "B5001", "name": "Vitamin C Face Serum",      "category": "beauty", "base_price": 1199},
    {"product_id": "B5002", "name": "Sunscreen SPF 50",          "category": "beauty", "base_price": 799},
    {"product_id": "B5003", "name": "Hair Growth Oil",           "category": "beauty", "base_price": 699},
    {"product_id": "B5004", "name": "Moisturiser 100ml",         "category": "beauty", "base_price": 599},
    {"product_id": "B5005", "name": "Lipstick Set of 3",         "category": "beauty", "base_price": 999},
    {"product_id": "B5006", "name": "Beard Grooming Kit",        "category": "beauty", "base_price": 1499},
    {"product_id": "B5007", "name": "Charcoal Face Wash",        "category": "beauty", "base_price": 399},
    {"product_id": "B5008", "name": "Perfume EDP 100ml",         "category": "beauty", "base_price": 2999},

    # Sports (6 products)
    {"product_id": "S6001", "name": "Running Shoes",             "category": "sports", "base_price": 3499},
    {"product_id": "S6002", "name": "Yoga Mat Anti-Slip",        "category": "sports", "base_price": 1299},
    {"product_id": "S6003", "name": "Resistance Bands Set",      "category": "sports", "base_price": 799},
    {"product_id": "S6004", "name": "Cricket Bat English Willow","category": "sports", "base_price": 4999},
    {"product_id": "S6005", "name": "Whey Protein 1kg",          "category": "sports", "base_price": 2999},
    {"product_id": "S6006", "name": "Badminton Racket Set",      "category": "sports", "base_price": 1799},
]


def now_iso() -> str:
    return datetime.now(UTC).isoformat()


def money(value: float | int) -> float:
    return float(Decimal(value).quantize(Decimal("0.01")))


def common_customer() -> dict:
    return {
        "customer_id": f"C{random.randint(10000, 99999)}",
        "customer_name": fake.name(),
        "customer_segment": random.choice(CUSTOMER_SEGMENTS),
        "city": random.choice(CITIES),
    }


def product() -> dict:
    selected = random.choice(PRODUCTS)
    price_multiplier = random.uniform(0.85, 1.20)
    return {
        **selected,
        "price": money(selected["base_price"] * price_multiplier),
    }


def user_click_event() -> dict:
    item = product()
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "user_click",
        "event_ts": now_iso(),
        **common_customer(),
        "session_id": str(uuid.uuid4()),
        "product_id": item["product_id"],
        "product_name": item["name"],
        "category": item["category"],
        "page": random.choice(["home", "search", "product_detail", "recommendations"]),
        "device": random.choice(["mobile", "desktop", "tablet"]),
    }


def cart_event() -> dict:
    item = product()
    quantity = random.randint(1, 3)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "cart_event",
        "event_ts": now_iso(),
        **common_customer(),
        "session_id": str(uuid.uuid4()),
        "product_id": item["product_id"],
        "product_name": item["name"],
        "category": item["category"],
        "quantity": quantity,
        "cart_value": money(item["price"] * quantity),
        "action": random.choice(["add_to_cart", "remove_from_cart"]),
    }


def order_event() -> dict:
    item = product()
    quantity = random.randint(1, 5)
    discount = random.choice([0, 5, 10, 15])
    gross_amount = item["price"] * quantity
    net_amount = gross_amount * (1 - discount / 100)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "order",
        "event_ts": now_iso(),
        **common_customer(),
        "order_id": f"O{uuid.uuid4().hex[:10].upper()}",
        "product_id": item["product_id"],
        "product_name": item["name"],
        "category": item["category"],
        "quantity": quantity,
        "gross_amount": money(gross_amount),
        "discount_percent": discount,
        "net_amount": money(net_amount),
        "order_status": random.choice(["created", "confirmed", "cancelled"]),
    }


def payment_event() -> dict:
    customer = common_customer()
    amount = money(random.uniform(250, 25000))
    failed = random.random() < 0.12
    high_risk = amount > 18000 and customer["customer_segment"] == "new"
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "payment",
        "event_ts": now_iso(),
        **customer,
        "payment_id": f"PAY{uuid.uuid4().hex[:10].upper()}",
        "order_id": f"O{uuid.uuid4().hex[:10].upper()}",
        "amount": amount,
        "payment_method": random.choice(["upi", "card", "netbanking", "wallet", "cod"]),
        "payment_status": "failed" if failed else "success",
        "failure_reason": random.choice(["bank_declined", "timeout", "insufficient_funds"]) if failed else None,
        "risk_score": random.randint(75, 99) if high_risk else random.randint(1, 74),
    }


def inventory_event() -> dict:
    item = product()
    current_stock = random.randint(0, 500)
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "inventory_event",
        "event_ts": now_iso(),
        "product_id": item["product_id"],
        "product_name": item["name"],
        "category": item["category"],
        "warehouse_city": random.choice(CITIES),
        "stock_change": random.randint(-20, 50),
        "current_stock": current_stock,
        "stock_status": "low_stock" if current_stock < 30 else "healthy",
    }


EVENT_BUILDERS = [
    ("user_click",      user_click_event,  0.35),
    ("cart_event",      cart_event,        0.20),
    ("order",           order_event,       0.25),
    ("payment",         payment_event,     0.15),
    ("inventory_event", inventory_event,   0.05),
]


def choose_event_builder():
    event_names, builders, weights = zip(*EVENT_BUILDERS, strict=True)
    index = random.choices(range(len(builders)), weights=weights, k=1)[0]
    return event_names[index], builders[index]


def create_producer() -> KafkaProducer:
    bootstrap_servers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9094")
    for attempt in range(1, 31):
        try:
            return KafkaProducer(
                bootstrap_servers=bootstrap_servers,
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda value: value.encode("utf-8"),
                linger_ms=50,
            )
        except NoBrokersAvailable:
            print(f"Kafka broker not ready yet, retrying connection {attempt}/30...", flush=True)
            time.sleep(2)

    raise NoBrokersAvailable()


def main() -> None:
    producer = create_producer()
    events_per_second = int(os.getenv("EVENTS_PER_SECOND", "5"))
    sleep_seconds = 1 / max(events_per_second, 1)

    print(f"Streaming ecommerce events at {events_per_second} events/sec across {len(PRODUCTS)} products", flush=True)
    while True:
        event_name, builder = choose_event_builder()
        event = builder()
        topic = TOPICS[event_name]
        producer.send(topic, key=event["event_id"], value=event)
        producer.flush()
        print(f"{topic}: {event['event_id']}", flush=True)
        time.sleep(sleep_seconds)


if __name__ == "__main__":
    main()
