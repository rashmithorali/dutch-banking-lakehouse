from pathlib import Path
from src.hybrid_banking_agent import UC_TOOL_NAMES, SYSTEM_PROMPT


def test_uc_tools_are_scoped_to_gold_schema():
    assert len(UC_TOOL_NAMES) == 3
    for fn in UC_TOOL_NAMES:
        assert fn.startswith("workspace.banking_gold."), f"Tool {fn} must live in banking_gold"


def test_system_prompt_enforces_pii_and_grounding_guardrails():
    prompt_lower = SYSTEM_PROMPT.lower()
    assert "pii" in prompt_lower
    assert "unity catalog" in prompt_lower


def test_sql_tool_definitions_exist():
    sql_file = Path("sql/02_uc_ai_agent_tools.sql")
    assert sql_file.exists()
    content = sql_file.read_text(encoding="utf-8")
    for fn in UC_TOOL_NAMES:
        assert fn in content