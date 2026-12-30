import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

TX_TOPIC = "transactions"
CUSTOMERS = ["CUST_101", "CUST_102", "CUST_103", "CUST_104"]
CURRENCIES = ["EUR", "USD", "GBP", "CHF"]
MERCHANTS = ["Albert Heijn", "Coolblue", "NS Reizen", "Amazon EU", "Bol.com"]
STATUSES = ["COMPLETED", "COMPLETED", "COMPLETED", "FAILED", "PENDING"]


def generate_transaction() -> dict:
    return {
        "tx_id": f"TX_{uuid.uuid4().hex[:12].upper()}",
        "customer_id": random.choice(CUSTOMERS),
        "merchant": random.choice(MERCHANTS),
        "amount": round(random.uniform(5.0, 1200.0), 2),
        "currency": random.choice(CURRENCIES),
        "status": random.choice(STATUSES),
        "tx_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def run_producer(bootstrap_servers: str = "localhost:9092", count: int = 10, delay: float = 0.5):
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
    )
    try:
        for i in range(count):
            tx = generate_transaction()
            # Key by customer_id so all events for a customer stay ordered in the same partition
            key = tx["customer_id"].encode("utf-8")
            producer.send(TX_TOPIC, key=key, value=tx)
            print(f"[{i+1}/{count}] Sent {tx['tx_id']} ({tx['customer_id']} - {tx['amount']} {tx['currency']})")
            time.sleep(delay)
        producer.flush()
    finally:
        producer.close()


if __name__ == "__main__":
    run_producer()