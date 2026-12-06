import argparse
import io
import json
import random
from datetime import datetime, timedelta, timezone
import pandas as pd
from faker import Faker
from databricks.sdk import WorkspaceClient

fake = Faker("nl_NL")
Faker.seed(42)
random.seed(42)

UC_VOLUME_BASE = "/Volumes/workspace/banking_bronze/landing_zone"


def generate_customers(num_rows: int = 200) -> pd.DataFrame:
    """Source 2: Customer KYC Master (CSV) with Dutch IBANs and risk tiers."""
    banks = ["ABNA", "RABO", "INGB", "SNSB"]
    records = []
    for i in range(1, num_rows + 1):
        bank = random.choice(banks)
        iban = f"NL{random.randint(10,99)}{bank}0{random.randint(100000000, 999999999)}"
        records.append({
            "customer_id": f"CUST-{i:05d}",
            "iban": iban,
            "full_name": fake.name(),
            "city": fake.city(),
            "kyc_risk_tier": random.choices(["LOW", "MEDIUM", "HIGH"], weights=[0.75, 0.20, 0.05])[0],
            "updated_at": datetime.now(timezone.utc).isoformat(),
            "op_type": "I"
        })
    return pd.DataFrame(records)


def generate_sanctions() -> pd.DataFrame:
    """Source 3: Sanctions & Fraud Watchlist (Parquet)."""
    flagged = [
        {"flagged_iban": "NL91ABNA0999888777", "reason": "Shell entity alert", "risk_score": 95},
        {"flagged_iban": "NL44RABO0111222333", "reason": "High-risk jurisdiction", "risk_score": 88},
        {"flagged_iban": "NL12INGB0555666777", "reason": "Structuring investigation", "risk_score": 91},
    ]
    return pd.DataFrame(flagged)


def generate_transactions(customers_df: pd.DataFrame, batch_num: int, num_rows: int = 1000) -> str:
    """Source 1: SEPA & iDEAL Transactions (NDJSON) with duplicates, late arrivals, and drift."""
    now = datetime.now(timezone.utc)
    ibans = customers_df["iban"].tolist()
    sanctioned_ibans = ["NL91ABNA0999888777", "NL44RABO0111222333"]
    txs = []
    DUTCH_MERCHANT_NARRATIVES = [
        "Betaalautomaat Albert Heijn 1492 Utrecht",
        "NS Reizigers Den Haag Centraal",
        "OVpay GVB Amsterdam Metro",
        "Tikkie betaling groepsdiner",
        "Jumbo Supermarkten Rotterdam",
        "Vattenfall Energie Nederland B.V.",
        "ING Hypotheken maandtermijn",
        "Bol.com B.V. Utrecht",
        "International Wire Transfer - Unverified Beneficiary",
        "Coolblue B.V. Rotterdam",
    ]

    for i in range(num_rows):
        tx_id = f"TX-{batch_num}-{i:06d}"
        is_late = random.random() < 0.03
        delay_hours = random.uniform(2, 48) if is_late else random.uniform(0, 0.5)
        event_ts = (now - timedelta(hours=delay_hours)).isoformat()

        counterparty = random.choice(sanctioned_ibans) if random.random() < 0.02 else fake.iban()
        record = {
            "tx_id": tx_id,
            "iban": random.choice(ibans),
            "counterparty_iban": counterparty,
            "amount_eur": round(random.uniform(5.0, 12500.0), 2),
            "payment_method": random.choices(["iDEAL", "SEPA", "Tikkie"], weights=[0.55, 0.30, 0.15])[0],
            "status": "SETTLED",
            "event_timestamp": event_ts,
            "ingestion_timestamp": now.isoformat(),
        }

        if batch_num >= 2:
            record["device_os"] = random.choice(["iOS", "Android", "Web"])

        if batch_num >= 3:
            record["merchant_description"] = random.choice(DUTCH_MERCHANT_NARRATIVES)

        txs.append(record)

    duplicates = random.sample(txs, k=int(num_rows * 0.05))
    txs.extend(duplicates)

    if batch_num >= 2:
        corrupt_row = txs[0].copy()
        corrupt_row["tx_id"] = f"TX-{batch_num}-CORRUPT"
        corrupt_row["amount_eur"] = "INVALID_AMOUNT_STRING"
        txs.append(corrupt_row)

    return "\n".join(json.dumps(r) for r in txs)


def upload_to_volume(uc_client: WorkspaceClient, rel_path: str, data_bytes: bytes):
    uc_path = f"{UC_VOLUME_BASE}/{rel_path}"
    uc_client.files.upload(uc_path, io.BytesIO(data_bytes), overwrite=True)
    print(f"Uploaded -> {uc_path}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch", type=int, default=1, help="Batch number (1=baseline, 2=schema drift + corrupt row, 3=merchant_description drift)")
    args = parser.parse_args()

    # Automatically reads your saved Databricks CLI profile (~/.databrickscfg)
    uc_client = WorkspaceClient()
    ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

    cust_df = generate_customers(200)
    upload_to_volume(
        uc_client,
        f"customers/customers_batch{args.batch}_{ts_tag}.csv",
        cust_df.to_csv(index=False).encode("utf-8")
    )

    sanc_buf = io.BytesIO()
    generate_sanctions().to_parquet(sanc_buf, index=False)
    upload_to_volume(
        uc_client,
        f"sanctions/sanctions_batch{args.batch}_{ts_tag}.parquet",
        sanc_buf.getvalue()
    )

    tx_ndjson = generate_transactions(cust_df, args.batch, num_rows=1000)
    upload_to_volume(
        uc_client,
        f"transactions/transactions_batch{args.batch}_{ts_tag}.json",
        tx_ndjson.encode("utf-8")
    )


if __name__ == "__main__":
    main()