import os
import mlflow
from openai import OpenAI
from unitycatalog.ai.core.databricks import DatabricksFunctionClient
from unitycatalog.ai.openai.toolkit import UCFunctionToolkit
from unitycatalog.ai.openai.utils import generate_tool_call_messages

# Register our three governed Unity Catalog SQL functions
UC_TOOL_NAMES = [
    "workspace.banking_gold.get_spending_by_category",
    "workspace.banking_gold.get_high_value_transactions",
    "workspace.banking_gold.get_masked_customer_summary",
]

SYSTEM_PROMPT = """You are a governed Dutch Banking Compliance & Analytics Assistant.
Rules:
1. Always use the provided Unity Catalog tools to retrieve figures—never guess numbers.
2. Never attempt to unmask or reconstruct redacted PII (such as masked IBANs or BSNs).
3. Cite which Unity Catalog function produced the data in your response."""
 

def run_compliance_agent(question: str, model_endpoint: str = "databricks-meta-llama-3-3-70b-instruct") -> str:
    """Executes a tool-calling compliance query with MLflow tracing enabled."""
    mlflow.set_tracking_uri("databricks")
    mlflow.set_experiment("/Users/rashmithorali@gmail.com/dutch-banking-compliance-agent")
    mlflow.openai.autolog()

    uc_client = DatabricksFunctionClient(warehouse_id="56aa89a0efbcf0e2")
    toolkit = UCFunctionToolkit(function_names=UC_TOOL_NAMES, client=uc_client)

    # Connect to Databricks Foundation Model API via OpenAI-compatible client
    host = os.environ["DATABRICKS_HOST"].rstrip("/")
    token = os.environ["DATABRICKS_TOKEN"]
    llm = OpenAI(api_key=token, base_url=f"{host}/serving-endpoints")

    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content": question},
    ]

    for _ in range(5):
        response = llm.chat.completions.create(
            model=model_endpoint,
            messages=messages,
            tools=toolkit.tools,
        )
        choice = response.choices[0]
        if not choice.message.tool_calls:
            return choice.message.content or ""

        messages.extend(generate_tool_call_messages(response=response, client=uc_client))

    raise RuntimeError("Agent exceeded maximum tool-calling iterations.")


if __name__ == "__main__":
    sample_q = "What is our total EUR volume in Groceries & Retail, and are there any transactions over 5000 EUR?"
    print(run_compliance_agent(sample_q))