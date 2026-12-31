
import dataclasses
import pathlib
import yaml
from src.banking_etl.config import BRONZE_SCHEMA, CATALOG, BRONZE_FEEDS, GOLD_SCHEMA, SILVER_SCHEMA, FeedConfig


def test_medallion_namespace_contracts():
    assert CATALOG == "workspace"
    assert BRONZE_SCHEMA == "banking_bronze"
    assert SILVER_SCHEMA == "banking_silver"
    assert GOLD_SCHEMA == "banking_gold"


def test_feed_configs_are_immutable_and_complete():
    assert len(BRONZE_FEEDS) == 3
    table_names = set()
    for cfg in BRONZE_FEEDS:
        assert isinstance(cfg, FeedConfig)
        assert dataclasses.is_dataclass(cfg)
        assert cfg.__dataclass_params__.frozen is True
        table_names.add(cfg.table_name)
        assert cfg.schema_hints is not None

    assert table_names == {"customers_raw", "sanctions_raw", "transactions_raw"}


def test_transactions_schema_hints_enforce_numeric_amount():
    tx_cfg = next(cfg for cfg in BRONZE_FEEDS if cfg.table_name == "transactions_raw")
    assert "amount_eur DOUBLE" in tx_cfg.schema_hints
    assert "event_timestamp TIMESTAMP" in tx_cfg.schema_hints


def test_dbt_gold_contract_covers_dutch_payment_rails():
    schema_path = pathlib.Path("dbt_banking/models/marts/schema.yml")
    with schema_path.open("r", encoding="utf-8") as f:
        schema_doc = yaml.safe_load(f)

    fct_tx = next(m for m in schema_doc["models"] if m["name"] == "fct_transactions")
    pm_col = next(c for c in fct_tx["columns"] if c["name"] == "payment_method")
    accepted_test = next(t for t in pm_col["tests"] if isinstance(t, dict) and "accepted_values" in t)

    expected_rails = {"iDEAL", "Tikkie", "SEPA_INSTANT", "SEPA_CREDIT", "DIRECT_DEBIT"}
    assert expected_rails.issubset(set(accepted_test["accepted_values"]["values"]))