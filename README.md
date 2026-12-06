# dutch-banking-lakehouse

## Milestone 6: Governed AI-Native Compliance & AML Investigator Layer

Rather than giving an LLM direct `SELECT *` access to Gold tables (which risks SQL schema hallucination and GDPR PII leakage), this layer exposes **parameterized Unity Catalog SQL Functions** as strictly scoped, read-only tools for a Foundation Model (`Meta Llama 3.3 70B`).

### Architecture
`Compliance Officer Prompt` $\rightarrow$ `AI Agent (Llama 3.3 70B + MLflow Tracing)` $\rightarrow$ `Unity Catalog SQL Tools (workspace.banking_gold.*)` $\rightarrow$ `Dynamic PII-Masked Gold Tables`

### Key Governance Controls
* **Zero Raw SQL Generation:** The LLM can only invoke pre-registered Unity Catalog functions (`get_spending_by_category`, `get_high_value_transactions`, `get_masked_customer_summary`) with typed parameters.
* **Dynamic PII Masking Enforcement:** Executing `get_masked_customer_summary('CUST-00001')` returns `*** (REDACTED)` for `full_name` and `NL13******3790` for `iban` at the catalog layer before data ever reaches the LLM context window.
* **Full Auditability via MLflow Tracing:** Every prompt, tool-call argument, SQL execution latency, and final response is logged for compliance auditing.


Local CLI Run:
![alt text](image.png)