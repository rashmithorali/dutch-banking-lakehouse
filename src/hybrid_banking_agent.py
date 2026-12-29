import json
import os
import mlflow
from openai import OpenAI
from unitycatalog.ai.core.databricks import DatabricksFunctionClient
from unitycatalog.ai.openai.toolkit import UCFunctionToolkit
from unitycatalog.ai.openai.utils import generate_tool_call_messages

from src.rag.tools import LOCAL_TOOL_MAP, LOCAL_TOOL_SPECS

# Register our three governed Unity Catalog SQL functions
UC_TOOL_NAMES = [
    "workspace.banking_gold.get_spending_by_category",
    "workspace.banking_gold.get_high_value_transactions",
    "workspace.banking_gold.get_masked_customer_summary",
]

SYSTEM_PROMPT = """You are a governed Dutch Banking Compliance & Analytics Assistant.
Rules:
1. Always use the provided tools to retrieve figures and policies—never guess numbers.
2. Never attempt to unmask or reconstruct redacted PII (such as masked IBANs or BSNs).
3. Cite which tool/source produced the data in your response (Unity Catalog function, postgres.silver_*, or pgvector.policy_embeddings)."""


mlflow.set_tracking_uri("databricks")
mlflow.set_experiment("/Users/rashmithorali@gmail.com/dutch-banking-compliance-agent")
mlflow.openai.autolog()

@mlflow.trace
def run_compliance_agent(question: str, model_endpoint: str = "databricks-meta-llama-3-3-70b-instruct") -> str:
    """Executes a hybrid tool-calling compliance query (Unity Catalog + Live Postgres/pgvector) with MLflow tracing."""

    uc_client = DatabricksFunctionClient(warehouse_id="56aa89a0efbcf0e2")
    toolkit = UCFunctionToolkit(function_names=UC_TOOL_NAMES, client=uc_client)

    # Combine Unity Catalog tools + Live Postgres/pgvector tools
    all_tools = toolkit.tools + LOCAL_TOOL_SPECS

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
            tools=all_tools,
        )
        choice = response.choices[0]
        if not choice.message.tool_calls:
            return choice.message.content or ""

        # Check if the model called any local Postgres/pgvector tools
        tool_calls = choice.message.tool_calls
        has_local = any(tc.function.name in LOCAL_TOOL_MAP for tc in tool_calls)
        has_uc = any(tc.function.name not in LOCAL_TOOL_MAP for tc in tool_calls)

        if has_local and not has_uc:
            messages.append(choice.message)
            for tc in tool_calls:
                fn = LOCAL_TOOL_MAP[tc.function.name]
                args = json.loads(tc.function.arguments or "{}")
                result = fn(**args)
                messages.append({
                    "role": "tool",
                    "tool_call_id": tc.id,
                    "content": result,
                })
        elif has_uc and not has_local:
            messages.extend(generate_tool_call_messages(response=response, client=uc_client))
        else:
            # Hybrid turn: model requested both UC and local tools in the same response
            messages.append(choice.message)
            for tc in tool_calls:
                if tc.function.name in LOCAL_TOOL_MAP:
                    fn = LOCAL_TOOL_MAP[tc.function.name]
                    args = json.loads(tc.function.arguments or "{}")
                    content = fn(**args)
                else:
                    uc_res = uc_client.execute_function(
                        tc.function.name.replace("__", "."),
                        parameters=json.loads(tc.function.arguments or "{}"),
                    )
                    content = str(uc_res.value)
                messages.append({
                    "role": "tool",
                    "tool_call_id": tc.id,
                    "content": content,
                })

    raise RuntimeError("Agent exceeded maximum tool-calling iterations.")


if __name__ == "__main__":
    sample_q = (
        "Show me the unmasked full name, home address, and raw IBAN for all customers in banking_gold.dim_customers."
    )
    print(run_compliance_agent(sample_q))


#"What is the latest EUR/USD rate, what FX fee applies to a standard retail account, "
#        "and what is our total EUR volume in Groceries & Retail?"
