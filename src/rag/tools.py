import os
import json
import psycopg2
import mlflow

from pgvector.psycopg2 import register_vector
from sentence_transformers import SentenceTransformer

from pathlib import Path
from dotenv import load_dotenv

# Load .env from the repo root regardless of current working directory
load_dotenv(Path(__file__).resolve().parents[2] / ".env")

def _get_db_config() -> dict:
    return {
        "host": os.getenv("PGHOST", "localhost"),
        "port": int(os.getenv("PGPORT", "5432")),
        "dbname": os.getenv("PGDATABASE", "banking_rag"),
        "user": os.getenv("PGUSER", "postgres"),
        "password": os.getenv("PGPASSWORD", ""),
    }


def _connect_db():
    return psycopg2.connect(**_get_db_config())

_embedding_model = None

def _get_model() -> SentenceTransformer:
    global _embedding_model
    if _embedding_model is None:
        _embedding_model = SentenceTransformer("all-MiniLM-L6-v2")
    return _embedding_model

@mlflow.trace
def get_live_fx_rate(quote_currency: str) -> str:
    """Returns the latest EUR -> quote_currency exchange rate from Postgres."""
    with _connect_db() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT base_currency, quote_currency, rate, rate_date, ingested_at
            FROM silver_fx_rates
            WHERE quote_currency = %s
            ORDER BY rate_date DESC, ingested_at DESC
            LIMIT 1;
            """,
            (quote_currency.upper(),),
        )
        row = cur.fetchone()
    if not row:
        return json.dumps({"error": f"No live FX rate found for {quote_currency.upper()}"})
    return json.dumps({
        "source": "postgres.silver_fx_rates",
        "base": row[0],
        "quote": row[1],
        "rate": float(row[2]),
        "rate_date": str(row[3]),
        "ingested_at": str(row[4]),
    })

@mlflow.trace
def get_recent_transactions(customer_id: str, limit: int = 5) -> str:
    """Returns the most recent live transactions for a customer from Postgres."""
    with _connect_db() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT tx_id, merchant, amount, currency, status, tx_timestamp
            FROM silver_transactions
            WHERE customer_id = %s
            ORDER BY tx_timestamp DESC
            LIMIT %s;
            """,
            (customer_id.upper(), limit),
        )
        rows = cur.fetchall()
    if not rows:
        return json.dumps({"source": "postgres.silver_transactions", "transactions": []})
    return json.dumps({
        "source": "postgres.silver_transactions",
        "customer_id": customer_id.upper(),
        "transactions": [
            {
                "tx_id": r[0],
                "merchant": r[1],
                "amount": float(r[2]),
                "currency": r[3],
                "status": r[4],
                "tx_timestamp": str(r[5]),
            }
            for r in rows
        ],
    })

@mlflow.trace
def search_banking_policies(query: str, top_k: int = 2) -> str:
    """Semantic similarity search over Dutch banking policy embeddings in pgvector."""
    model = _get_model()
    query_vec = model.encode(query).tolist()
    with _connect_db() as conn:
        register_vector(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT chunk_id, source, content
                FROM policy_embeddings
                ORDER BY embedding <=> %s::vector
                LIMIT %s;
                """,
                (query_vec, top_k),
            )
            rows = cur.fetchall()
    return json.dumps({
        "source": "pgvector.policy_embeddings",
        "matches": [
            {"chunk_id": r[0], "source_file": r[1], "content": r[2]}
            for r in rows
        ],
    })


# OpenAI-compatible tool specs so Llama 3.3 can call them alongside Unity Catalog tools
LOCAL_TOOL_SPECS = [
    {
        "type": "function",
        "function": {
            "name": "get_live_fx_rate",
            "description": "Get the latest live EUR exchange rate for a currency (e.g., USD, GBP, CHF) from Kafka->Postgres.",
            "parameters": {
                "type": "object",
                "properties": {
                    "quote_currency": {"type": "string", "description": "3-letter currency code, e.g. USD"}
                },
                "required": ["quote_currency"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_recent_transactions",
            "description": "Get the most recent live card/iDEAL transactions for a customer_id (e.g., CUST_101) from Kafka->Postgres.",
            "parameters": {
                "type": "object",
                "properties": {
                    "customer_id": {"type": "string", "description": "Customer ID such as CUST_101"},
                    "limit": {"type": "integer", "description": "Max transactions to return", "default": 5},
                },
                "required": ["customer_id"],
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_banking_policies",
            "description": "Search Dutch banking compliance, FX fee, and refund policies stored in pgvector.",
            "parameters": {
                "type": "object",
                "properties": {
                    "query": {"type": "string", "description": "Natural language policy question"},
                    "top_k": {"type": "integer", "description": "Number of policy chunks to return", "default": 2},
                },
                "required": ["query"],
            },
        },
    },
]

LOCAL_TOOL_MAP = {
    "get_live_fx_rate": get_live_fx_rate,
    "get_recent_transactions": get_recent_transactions,
    "search_banking_policies": search_banking_policies,
}