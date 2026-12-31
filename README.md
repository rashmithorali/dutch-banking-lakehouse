# Dutch Banking Hybrid AI Lakehouse & Governed Agent Platform

An end-to-end data engineering and AI-native analytics platform built on **Databricks**, **Unity Catalog**, **dbt**, **PySpark**, **Kafka**, **PostgreSQL (`pgvector`)**, and **Databricks Asset Bundles (DABs)**.

Designed around Dutch retail banking operations and European regulatory standards (**GDPR** & **AML/KYC**), this project pairs batch ingestion into a **Databricks Medallion Lakehouse** with Kafka-to-**PostgreSQL** streaming for live lookups and `pgvector` policy RAG—orchestrated by a **Hybrid Banking Agent** that fuses governed Unity Catalog SQL tools and semantic policy retrieval, backed by automated evaluation gates and grouped MLflow audit traces.

---

## End-to-End Architecture

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ 1. INGESTION LAYER (Batch Auto Loader + Kafka Streaming)                     │
│    Batch: Raw Landing Files (JSON / CSV) ──► Databricks Bronze Delta Tables  │
│    Stream: API / Event Feeds ──► api_ingestor.py / producer ──► Kafka Topics │
└───────────────────────────────────────┬──────────────────────────────────────┘
                                        │
                                        ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ 2. LAKEHOUSE TRANSFORMATION, LIVE SERVING & RAG STORE                        │
│    Databricks Medallion: Bronze ──► Silver (IBAN Validation, Dedup,          │
│                                     Quarantine) ──► Gold Marts (dbt + AI)    │
│                                 ──► Unity Catalog (RBAC & PII Masking)       │
│                                                                              │
│    PostgreSQL: Kafka Consumer ──► silver_fx_rates & silver_transactions      │
│                Policy Docs    ──► embed_policies.py ──► pgvector             │
│                                   (policy_embeddings, 384-dim vectors)       │
└───────────────────────────────────────┬──────────────────────────────────────┘
                                        │
                                        ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ 3. HYBRID AI AGENT & EVAL LAYER (Llama 3.3 70B + UC Tools + RAG + MLflow)    │
│    User / Compliance Prompt ──► Agent Orchestration Loop (messages history)  │
│        ├──► UC Read-Only SQL Tools (structured Gold data + PII masking)      │
│        ├──► Live Postgres Tools (FX rates & recent transactions)             │
│        └──► search_banking_policies (pgvector cosine similarity RAG)         │
│                                     └──► Grouped Single-Row MLflow Traces    │
│                                     └──► Golden Eval Suite & Pass-Rate Gate  │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Engineering Highlights

### 1. Metadata-Driven PySpark & Kafka Ingestion (Bronze Layer)
- **Parameterized Auto Loader (`FeedConfig`):** Built a reusable, configuration-driven ingestion engine using Python dataclasses and Databricks Auto Loader (`cloudFiles`) to ingest multi-entity banking feeds (transactions, customers, accounts) incrementally with checkpointing and schema evolution.
- **Event Streaming & API Ingestion (`src/ingestion/api_ingestor.py`, `src/streaming/mock_tx_producer.py`):** Publishes external API/FX data and synthetic transaction events to Kafka topics alongside batch Bronze ingestion (`src/run_bronze.py`).
- **Auditability & Lineage:** Automatically enriches every ingested record with ingestion timestamps, source file metadata, and batch tracking columns.

### 2. Medallion Transformations (Databricks) & Live Serving (PostgreSQL)
- **Streaming Consumer to PostgreSQL (`src/streaming/consumer_to_silver.py`):** Consumes real-time Kafka FX and transaction events and writes them into PostgreSQL (`silver_fx_rates`, `silver_transactions`) for low-latency agent lookups—separate from the Databricks batch Medallion tables.
- **Batch Silver Transformations (`src/run_silver.py`):** Transforms Bronze Delta tables into Silver with Dutch IBAN validation, non-null primary key enforcement, deduplication of late-arriving records, and quarantine routing for malformed rows so downstream pipelines keep running.
- **Incremental dbt Models (`dbt_banking`):** Structured dimensional marts (`mart_transaction_enrichment`, customer spending summaries, high-value transaction monitors) with `dbt` source freshness checks, schema tests, and incremental merge strategies.
- **AI-Enriched Categorization:** Uses Databricks SQL AI Functions (`ai_classify`) inside the transformation layer to categorize raw merchant descriptions into standardized financial categories (e.g., *Groceries & Retail*, *Utilities*, *Transfers*).

### 3. Semantic Policy RAG Pipeline (`PostgreSQL` + `pgvector`)
- **Section-Based Chunking (`embed_policies.py`):** Chunks policy documents into logical sections (by heading/paragraph) rather than line-by-line to preserve full context.
- **Vector Embeddings:** Uses `SentenceTransformer` to encode each section into a **384-dimensional vector** and stores it in PostgreSQL with `pgvector` in the `policy_embeddings` table:

| Column | Description |
| :--- | :--- |
| `chunk_id` | Text identifier for the policy chunk |
| `source` | Source policy filename |
| `content` | Plain-text paragraph/section extracted from the policy document |
| `embedding` | 384-dimensional vector representation |

- **Semantic Retrieval (`search_banking_policies`):** Converts the user's question into a vector with the same model and runs **cosine similarity** search in PostgreSQL (`pgvector`) to retrieve the most relevant policy context—matching meaning rather than relying on keywords.

### 4. GDPR & Unity Catalog Data Governance
- **Dynamic PII Masking:** Protects sensitive customer attributes at the Unity Catalog layer so unauthorized queries or downstream consumers receive masked values (`*** (REDACTED)` for full names, `NL13******3790` for IBANs) without duplicating tables.
- **Role-Based Access Control (RBAC):** Separates raw landing/Bronze privileges from curated Gold analytical views and governed AI functions.

### 5. Hybrid AI Banking & Compliance Agent (`hybrid_banking_agent.py`)
- **Zero Ad-Hoc SQL Generation:** Rather than granting an LLM direct `SELECT` access to Gold tables, the agent invokes strictly scoped, parameterized **Unity Catalog SQL Table Functions** (`get_spending_by_category`, `get_high_value_transactions`, `get_masked_customer_summary`).
- **Explicit Agent Orchestration Loop:** Wraps `Meta Llama 3.3 70B` in a tool-calling loop (`run_compliance_agent_with_tools`) that appends assistant tool-call requests and subsequent tool outputs as separate, sequential dictionary entries in `messages`—combining structured UC tools with local RAG tool execution (`search_banking_policies`) and live FX lookups (`get_live_fx_rate`), while returning the list of invoked tools for evaluation and telemetry.
- **Catalog-Enforced Privacy:** PII masking is enforced inside Unity Catalog *before* query results enter the LLM context window.
- **Full Audit Trail with MLflow Tracing:** Captures prompts, tool-call arguments, SQL execution latency, RAG retrievals, and final responses as clean **grouped single-row MLflow traces** (`mlflow.openai.autolog()`) to support Suspicious Activity Report (SAR) audits.

### 6. Automated Agent Evaluation Harness (`src/evals/`)
- **Golden Dataset (`golden_queries.jsonl`):** JSON Lines test suite covering **hybrid** (FX + Policy RAG + UC SQL), **RAG-only**, **SQL-only**, and **guardrail/refusal** queries.
- **Deterministic Scorers (`scorers.py`):** Offline-testable Python assertions validating expected tool routing, case-insensitive fact presence, forbidden PII/leakage strings (`must_not_contain`), and latency SLAs.
- **Live Eval Runner & Gate (`run_evals.py`):** Replays the golden suite via `run_compliance_agent_with_tools`, prints per-case `[PASS]` / `[FAIL]` results, and exits non-zero if pass rate falls below `--min-pass-rate`.

### 7. Infrastructure-as-Code & CI/CD
- **Externalized Configuration (`.env` ):** Keeps PostgreSQL credentials, Databricks tokens, and MLflow experiment paths out of source control via `python-dotenv` locally (mapped to CI/CD secrets or secret managers in deployment).
- **Databricks Asset Bundles (`databricks.yml`):** Defines workflows, serverless environments, and target environments (`dev` / `ci`) declaratively as code.
- **Automated Testing (`pytest`):** Includes offline unit, scorer, and governance tests verifying transformation logic, scoring rules, SQL injection escaping, unauthorized tool blocking, and PII redaction.


---

## Repository Structure

```text
dutch-banking-lakehouse/
├── databricks.yml                    # Databricks Asset Bundles (DAB) deployment config
├── pyproject.toml                    # Project dependencies and tooling configuration
├── requirements.txt                  # Python runtime dependencies
├── src/
│   ├── banking_etl/                  # Bronze/Silver PySpark Auto Loader & transform modules
│   │   ├── bronze_loader.py          # Auto Loader incremental Bronze ingestion
│   │   ├── config.py                 # FeedConfig dataclasses & pipeline settings
│   │   └── silver_transforms.py      # IBAN validation, deduplication & quarantine logic
│   ├── evals/                        # Agent evaluation harness
│   │   ├── golden_queries.jsonl      # Golden eval cases (hybrid, RAG, SQL, guardrail)
│   │   ├── scorers.py                # Deterministic tool, fact, guardrail & latency scorers
│   │   └── run_evals.py              # Live eval runner with --min-pass-rate gate
│   ├── ingestion/
│   │   └── api_ingestor.py           # API / FX ingestion into pipeline & Kafka
│   ├── rag/
│   │   ├── embed_policies.py         # Policy chunking & SentenceTransformer -> pgvector loader
│   │   └── tools.py                  # RAG & helper tools (search_banking_policies)
│   ├── streaming/
│   │   ├── mock_tx_producer.py       # Kafka transaction topic producer
│   │   └── consumer_to_silver.py     # Kafka consumer writing live feeds to PostgreSQL
│   ├── hybrid_banking_agent.py       # Hybrid LLM agent (UC SQL + pgvector RAG) + MLflow tracing
│   ├── run_bronze.py                 # Bronze ingestion entrypoint
│   └── run_silver.py                 # Silver transformation entrypoint
├── dbt_banking/                      # dbt Core project (staging, intermediate, Gold marts, tests)
├── sql/
│   ├── 01_uc_governance.sql          # Catalog, schemas, and dynamic PII masking policies
│   └── 02_uc_ai_agent_tools.sql      # Read-only Unity Catalog SQL functions for the AI agent
├── tests/
│   ├── test_api_ingestor.py          # API ingestor tests
│   ├── test_config.py                # General repository/utility tests
│   ├── test_eval_scorers.py          # Offline unit tests for eval scoring logic
│   ├── test_hybrid_banking_agent.py  # Automated guardrails & PII masking verification tests
│   └── test_silver_transforms.py     # Silver transformation & data quality unit tests
└── assets/                           # Architecture diagrams & execution screenshots
```

---

## Tech Stack

- **Compute & Lakehouse:** Databricks, Apache Spark (PySpark, Spark SQL, Structured Streaming, Auto Loader), Delta Lake
- **Streaming & Serving:** Apache Kafka, PostgreSQL, `pgvector`
- **Governance & Catalog:** Databricks Unity Catalog (Dynamic Data Masking, Table Functions, Lineage)
- **Analytics Engineering:** dbt Core (`dbt-databricks`), SQL
- **AI, RAG & Observability:** Databricks Foundation Model APIs (`Meta Llama 3.3 70B`), `SentenceTransformer` (384-dim embeddings), OpenAI SDK, MLflow Tracing, Databricks SDK
- **DevOps & Quality:** Databricks Asset Bundles (DABs), GitHub Actions, Pytest, `uv`

---

## Getting Started

### 1. Prerequisites
- Python 3.12+
- Databricks Workspace with Unity Catalog enabled and a SQL Warehouse
- Databricks CLI configured (`~/.databrickscfg`) or a Personal Access Token (PAT)
- Running Kafka broker and PostgreSQL instance with the `pgvector` extension enabled (for the hybrid streaming & RAG components)

### 2. Local Environment Setup
```bash
# Clone the repository
git clone [https://github.com/rashmithorali/dutch-banking-lakehouse.git](https://github.com/rashmithorali/dutch-banking-lakehouse.git)
cd dutch-banking-lakehouse

# Create virtual environment and install dependencies
uv venv
.venv\Scripts\Activate.ps1   # On Linux/macOS: source .venv/bin/activate
uv pip install -r requirements.txt

# Create a local .env file (git-ignored) with:
# DATABRICKS_HOST, DATABRICKS_TOKEN, DATABRICKS_WAREHOUSE_ID,
# MLFLOW_EXPERIMENT_PATH, PGHOST, PGPORT, PGDATABASE, PGUSER, PGPASSWORD

```

### 3. Deploy Lakehouse Pipelines via Databricks Asset Bundles
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run banking_lakehouse_etl -t dev
```

**Orchestrated Lakehouse Workflow (Databricks Jobs / DAB Deployment):**
![Databricks Lakehouse Workflow DAG](assets/01_databricks_workflow_dag.png)

### 4. Run Streaming, Ingestion & Build Policy Embeddings
```bash
# Publish mock transaction events to Kafka
python src/streaming/mock_tx_producer.py

# Consume Kafka topic and write live FX/transaction events to PostgreSQL
python src/streaming/consumer_to_silver.py

# Run API/FX ingestion
python src/ingestion/api_ingestor.py

# Chunk policy documents, generate 384-dim vectors, and load policy_embeddings in Postgres
python src/rag/embed_policies.py
```

### 5. Run the Hybrid AI Agent (with .env loaded)
Set your Databricks workspace credentials in PowerShell:
```powershell
$env:DATABRICKS_HOST = "https://<your-workspace>.cloud.databricks.com"
$env:DATABRICKS_TOKEN = "<your-databricks-pat>"
$env:DATABRICKS_WAREHOUSE_ID = "<your-sql-warehouse-id>"

python src/hybrid_banking_agent.py
```

**Sample Hybrid Agent Output (from Grouped MLflow Trace):**
```text
Prompt: "What is the latest EUR/USD rate, what FX fee applies to a standard retail account, and what is our total EUR volume in Groceries & Retail?"

Response:
The latest EUR/USD rate is 1.0677 as of 2026-12-28, according to postgres.silver_fx_rates.
For a standard retail account, the FX fee is a 0.5% markup on top of the daily ECB reference
rate for currency conversions from EUR to USD, GBP, or CHF, as per the policy chunk retrieved
from pgvector.policy_embeddings. Our total EUR volume in the Groceries & Retail category is
1,118,220.40 EUR, with an average ticket size of 6,178.01 EUR, based on 181 transactions, as
calculated by the workspace__banking_gold__get_spending_by_category function using data from
Unity Catalog.
```

### Live Governance, Tracing & Guardrail Verification

**1. Grouped Single-Row MLflow Trace (`hybrid_banking_agent.py`)**
![Grouped MLflow Trace](assets/05_mlflow_grouped_trace.png)

**2. Governed Multi-Tool Spend & Masked PII Investigation**
![Governed Multi-Tool Investigation](assets/03_playground_gdpr_masked_customer.png) 

**3. Unmasked PII & Raw Table Access Guardrail**
![GDPR PII Guardrail Refusal](assets/04_playground_pii_guardrail_refusal.png)

### 6. Run Governance & Unit Tests
```bash
# Offline unit, scorer, and governance tests
python -m pytest tests/
python -m src.evals.run_evals --min-pass-rate 0.75
```