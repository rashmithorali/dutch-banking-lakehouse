import json
import psycopg2
from kafka import KafkaConsumer

DB_CONFIG = {
    "host": "localhost",
    "port": 5432,
    "dbname": "banking_rag",
    "user": "postgres",
    "password": "password",
}


def init_tables(conn):
    with conn.cursor() as cur:
        cur.execute("""
            CREATE TABLE IF NOT EXISTS silver_fx_rates (
                event_id TEXT PRIMARY KEY,
                base_currency TEXT,
                quote_currency TEXT,
                rate DOUBLE PRECISION,
                rate_date DATE,
                ingested_at TIMESTAMPTZ
            );
        """)
        cur.execute("""
            CREATE TABLE IF NOT EXISTS silver_transactions (
                tx_id TEXT PRIMARY KEY,
                customer_id TEXT,
                merchant TEXT,
                amount DOUBLE PRECISION,
                currency TEXT,
                status TEXT,
                tx_timestamp TIMESTAMPTZ
            );
        """)
    conn.commit()


def run_consumer(bootstrap_servers: str = "localhost:9092", max_messages: int = 20):
    conn = psycopg2.connect(**DB_CONFIG)
    init_tables(conn)

    consumer = KafkaConsumer(
        "fx_rates",
        "transactions",
        bootstrap_servers=bootstrap_servers,
        group_id="banking-silver-loader",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=5000,
    )

    processed = 0
    try:
        for msg in consumer:
            data = msg.value
            with conn.cursor() as cur:
                if msg.topic == "fx_rates":
                    cur.execute(
                        """
                        INSERT INTO silver_fx_rates (event_id, base_currency, quote_currency, rate, rate_date, ingested_at)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        ON CONFLICT (event_id) DO NOTHING;
                        """,
                        (
                            data["event_id"],
                            data["base_currency"],
                            data["quote_currency"],
                            data["rate"],
                            data["rate_date"],
                            data["ingested_at"],
                        ),
                    )
                elif msg.topic == "transactions":
                    cur.execute(
                        """
                        INSERT INTO silver_transactions (tx_id, customer_id, merchant, amount, currency, status, tx_timestamp)
                        VALUES (%s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (tx_id) DO NOTHING;
                        """,
                        (
                            data["tx_id"],
                            data["customer_id"],
                            data["merchant"],
                            data["amount"],
                            data["currency"],
                            data["status"],
                            data["tx_timestamp"],
                        ),
                    )
            conn.commit()
            consumer.commit()
            processed += 1
            print(f"Loaded from {msg.topic} (partition={msg.partition}, offset={msg.offset})")
            if processed >= max_messages:
                break
    finally:
        consumer.close()
        conn.close()
        print(f"Consumer finished. Total processed: {processed}")


if __name__ == "__main__":
    run_consumer()