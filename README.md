# Dutch Banking Lakehouse & Governed AI Compliance Platform

An end-to-end data engineering and AI-native analytics platform built on **Databricks**, **Unity Catalog**, **dbt**, **PySpark**, and **Databricks Asset Bundles (DABs)**.

Designed around Dutch retail banking operations and European regulatory standards (**GDPR** & **AML/KYC**), this project ingests raw financial transactions and customer profiles into a Medallion Lakehouse, enforces automated data quality and dynamic PII masking, and exposes governed Gold-layer insights to an auditable AI Compliance Investigator Agent.

---

## End-to-End Architecture

```text
┌──────────────────────────────────────────────────────────────────────────────┐
│ 1. INGESTION LAYER (PySpark Auto Loader + Config-Driven Framework)           │
│    Raw Landing Files (JSON / CSV) ──► Bronze Delta Tables (Schema Evolution) │
└───────────────────────────────────────┬──────────────────────────────────────┘
                                        │
                                        ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ 2. TRANSFORMATION & GOVERNANCE (Medallion + dbt Core / Databricks SQL)       │
│    Bronze ──► Silver (Deduplication, IBAN Validation, Quarantine)            │
│           ──► Gold Marts (Dimensional Models + AI Enrichment via ai_classify)│
│           ──► Unity Catalog Governance (Row Filters & Dynamic PII Masking)   │
└───────────────────────────────────────┬──────────────────────────────────────┘
                                        │
                                        ▼
┌──────────────────────────────────────────────────────────────────────────────┐
│ 3. AI-NATIVE COMPLIANCE & AML LAYER (Llama 3.3 70B + UC Tools + MLflow)      │
│    Compliance Officer Prompt ──► AI Agent ──► UC Read-Only SQL Functions     │
│                                                  └─► MLflow Audit Traces     │
└──────────────────────────────────────────────────────────────────────────────┘
```

---

## Key Engineering Highlights

### 1. Metadata-Driven PySpark Ingestion (Bronze Layer)
* **Parameterized Auto Loader (`FeedConfig`):** Built a reusable, configuration-driven ingestion engine using Python dataclasses and Databricks Auto Loader (`cloudFiles`) to ingest multi-entity banking feeds (transactions, customers, accounts) incrementally with checkpointing and schema evolution.
* **Auditability & Lineage:** Automatically enriches every ingested record with ingestion timestamps, source file metadata, and batch tracking columns.

### 2. Medallion Transformations & dbt Modeling (Silver & Gold Layers)
* **Data Quality & Quarantine Enforcement:** Validates Dutch IBAN formats, enforces non-null primary keys, deduplicates late-arriving records, and routes malformed records to quarantine tables rather than failing downstream pipelines.
* **Incremental dbt Models (`dbt_banking`):** Structured dimensional marts (`mart_transaction_enrichment`, customer spending summaries, high-value transaction monitors) with `dbt` source freshness checks, schema tests, and incremental merge strategies.
* **AI-Enriched Categorization:** Uses Databricks SQL AI Functions (`ai_classify`) inside the transformation layer to categorize raw merchant descriptions into standardized financial categories (e.g., *Groceries & Retail*, *Utilities*, *Transfers*).

### 3. GDPR & Unity Catalog Data Governance
* **Dynamic PII Masking:** Protects sensitive customer attributes at the Unity Catalog layer so unauthorized queries or downstream consumers receive masked values (`*** (REDACTED)` for full names, `NL13******3790` for IBANs) without duplicating tables.
* **Role-Based Access Control (RBAC):** Separates raw landing/Bronze privileges from curated Gold analytical views and governed AI functions.

### 4. Governed AI-Native Compliance & AML Investigator Layer
* **Zero Ad-Hoc SQL Generation:** Rather than granting an LLM direct `SELECT` access to Gold tables, the agent invokes strictly scoped, parameterized **Unity Catalog SQL Table Functions** (`get_spending_by_category`, `get_high_value_transactions`, `get_masked_customer_summary`).
* **Catalog-Enforced Privacy:** PII masking is enforced inside Unity Catalog *before* query results enter the `Meta Llama 3.3 70B` context window.
* **Full Audit Trail with MLflow Tracing:** Captures every prompt, tool-call argument, SQL execution latency, and final response via `mlflow.openai.autolog()` to support Suspicious Activity Report (SAR) audits.

### 5. Infrastructure-as-Code & CI/CD
* **Databricks Asset Bundles (`databricks.yml`):** Defines workflows, compute clusters, and environment targets (`dev` / `prod`) declaratively as code.
* **Automated Testing (`pytest`):** Includes unit and governance tests verifying transformation logic, SQL injection escaping, unauthorized tool blocking, and PII redaction.

---

## Repository Structure

```text
dutch-banking-lakehouse/
├── databricks.yml                  # Databricks Asset Bundles (DAB) deployment config
├── pyproject.toml                  # Project dependencies and tooling configuration
├── requirements.txt                # Python runtime dependencies
├── src/
│   ├── banking_etl/bronze          # Parameterized PySpark Auto Loader framework (FeedConfig)
│   ├── banking_etl/silver          # Bronze-to-Silver cleansing & quarantine logic
│   └── ai_compliance_agent.py      # Governed LLM tool-calling agent + MLflow tracing
├── dbt_banking/                    # dbt Core project (staging, intermediate, Gold marts, tests)
├── sql/
│   ├── 01_unity_catalog_setup.sql  # Catalog, schemas, and dynamic PII masking policies
│   ├── 02_gold_ai_enrichment.sql   # Databricks SQL ai_classify enrichment pipelines
│   └── 03_uc_ai_agent_tools.sql    # Read-only Unity Catalog SQL functions for the AI agent
├── tests/
│   └── test_ai_governance.py       # Automated guardrails & PII masking verification tests
│   └── test_silver_transforms.py   # Automated guardrails & PII masking verification tests
└── assets/                         # Architecture diagrams & execution screenshots
```

---

## Tech Stack

* **Compute & Lakehouse:** Databricks, Apache Spark (PySpark, Spark SQL, Structured Streaming, Auto Loader), Delta Lake
* **Governance & Catalog:** Databricks Unity Catalog (Dynamic Data Masking, Table Functions, Lineage)
* **Analytics Engineering:** dbt Core (`dbt-databricks`), SQL
* **AI & Observability:** Databricks Foundation Model APIs (`Meta Llama 3.3 70B`), OpenAI SDK, MLflow Tracing, Databricks SDK
* **DevOps & Quality:** Databricks Asset Bundles (DABs), GitHub Actions, Pytest, `uv`

---

## Getting Started

### 1. Prerequisites
* Python 3.12+
* Databricks Workspace with Unity Catalog enabled and a SQL Warehouse
* Databricks CLI configured (`~/.databrickscfg`) or a Personal Access Token (PAT)

### 2. Local Environment Setup
```bash
# Clone the repository
git clone [https://github.com/rashmithorali/dutch-banking-lakehouse.git](https://github.com/rashmithorali/dutch-banking-lakehouse.git)
cd dutch-banking-lakehouse

# Create virtual environment and install dependencies
uv venv
.venv\Scripts\Activate.ps1   # On Linux/macOS: source .venv/bin/activate
uv pip install -r requirements.txt
```

### 3. Deploy Lakehouse Pipelines via Databricks Asset Bundles
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run banking_lakehouse_etl -t dev
```

**Orchestrated Lakehouse Workflow (Databricks Jobs / DAB Deployment):**
![Databricks Lakehouse Workflow DAG](assets/01_databricks_workflow_dag.png)

### 4. Run the AI Compliance Investigator Agent
Set your Databricks workspace credentials in PowerShell:
```powershell
$env:DATABRICKS_HOST = "https://<your-workspace>.cloud.databricks.com"
$env:DATABRICKS_TOKEN = "<your-databricks-pat>"
$env:DATABRICKS_WAREHOUSE_ID = "<your-sql-warehouse-id>"

python src/ai_compliance_agent.py
```

**Sample Compliance Investigation Output:**
```text
Prompt: "Summarize spending in Groceries & Retail and flag any transactions above 5000 EUR."

Response:
Our total EUR volume in Groceries & Retail is 8,078,515.69 EUR. There are 17 high-value
transactions exceeding the 5,000 EUR threshold, including 7 transactions within the
Groceries & Retail category.
```

### Live Governance & Guardrail Verification (Databricks AI Playground)

**1. Governed Multi-Tool Spend & Masked PII Investigation**
![Governed Multi-Tool Investigation](assets/03_playground_gdpr_masked_customer.png)

**2. Unmasked PII & Raw Table Access Guardrail**
![GDPR PII Guardrail Refusal](assets/04_playground_pii_guardrail_refusal.png)

### 5. Run Governance & Unit Tests
```bash
pytest tests/
```