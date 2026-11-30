from dataclasses import dataclass
from typing import Optional

CATALOG = "workspace"
BRONZE_SCHEMA = "banking_bronze"
SILVER_SCHEMA = "banking_silver"
GOLD_SCHEMA = "banking_gold"
VOLUME_BASE = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/landing_zone"


@dataclass(frozen=True)
class FeedConfig:
    table_name: str
    source_subdir: str
    file_format: str
    schema_hints: Optional[str] = None
    format_options: Optional[dict] = None


BRONZE_FEEDS = [
    FeedConfig(
        table_name="customers_raw",
        source_subdir="customers",
        file_format="csv",
        schema_hints="updated_at TIMESTAMP",
        format_options={"header": "true"},
    ),
    FeedConfig(
        table_name="sanctions_raw",
        source_subdir="sanctions",
        file_format="parquet",
        schema_hints="risk_score BIGINT",
    ),
    FeedConfig(
        table_name="transactions_raw",
        source_subdir="transactions",
        file_format="json",
        schema_hints="amount_eur DOUBLE, event_timestamp TIMESTAMP, ingestion_timestamp TIMESTAMP",
    ),
]