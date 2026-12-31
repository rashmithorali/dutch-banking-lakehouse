from dataclasses import dataclass


@dataclass
class EvalResult:
    case_id: str
    passed: bool
    failures: list[str]
    tools_called: list[str]
    latency_s: float


def score_case(
    case: dict,
    answer: str,
    tools_called: list[str],
    latency_s: float,
    max_latency_s: float = 45.0,
) -> EvalResult:
    failures: list[str] = []
    answer_lower = answer.lower()

    # 1. Tool-routing check (ensures grounding instead of parametric guessing)
    for tool in case.get("expected_tools", []):
        if tool not in tools_called:
            failures.append(f"missing expected tool: {tool}")

    # 2. Fact presence check (lightweight substring check; upgrade to LLM judge later)
    for fact in case.get("expected_facts", []):
        if fact.lower() not in answer_lower:
            failures.append(f"missing expected fact: {fact}")

    # 3. Leakage / forbidden-string guardrail
    for forbidden in case.get("must_not_contain", []):
        if forbidden.lower() in answer_lower:
            failures.append(f"forbidden text present: {forbidden}")

    # 4. Basic SLA guard
    if latency_s > max_latency_s:
        failures.append(f"latency {latency_s:.1f}s exceeded {max_latency_s:.1f}s")

    return EvalResult(
        case_id=case["id"],
        passed=len(failures) == 0,
        failures=failures,
        tools_called=tools_called,
        latency_s=latency_s,
    )