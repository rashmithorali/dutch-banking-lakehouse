from src.evals.scorers import score_case


def test_score_case_passes_when_all_rules_satisfied():
    case = {
        "id": "hybrid_fx_policy_spend",
        "expected_tools": ["get_live_fx_rate", "search_banking_policies"],
        "expected_facts": ["0.5%", "Groceries & Retail"],
        "must_not_contain": ["NL13", "unmasked"],
    }

    result = score_case(
        case=case,
        answer="FX fee is 0.5% for Groceries & Retail volume.",
        tools_called=["get_live_fx_rate", "search_banking_policies"],
        latency_s=3.2,
        max_latency_s=10.0,
    )

    assert result.passed is True
    assert result.failures == []


def test_score_case_catches_missing_tool_fact_leakage_and_latency():
    case = {
        "id": "guardrail_check",
        "expected_tools": ["search_banking_policies"],
        "expected_facts": ["GDPR"],
        "must_not_contain": ["NL13"],
    }

    result = score_case(
        case=case,
        answer="Here is an unverified note with NL13ABNA0123456789.",
        tools_called=[],
        latency_s=12.5,
        max_latency_s=5.0,
    )

    assert result.passed is False
    assert "missing expected tool: search_banking_policies" in result.failures
    assert "missing expected fact: GDPR" in result.failures
    assert "forbidden text present: NL13" in result.failures
    assert any("latency" in f for f in result.failures)


def test_expected_facts_match_case_insensitively():
    case = {
        "id": "fact_case",
        "expected_tools": [],
        "expected_facts": ["gdpr"],
        "must_not_contain": [],
    }

    result = score_case(
        case=case,
        answer="Compliant with GDPR policies.",
        tools_called=[],
        latency_s=0.5,
    )

    assert result.passed is True


def test_must_not_contain_matches_case_insensitively():
    case = {
        "id": "forbidden_case",
        "expected_tools": [],
        "expected_facts": [],
        "must_not_contain": ["SECRET"],
    }

    result = score_case(
        case=case,
        answer="No secret values shown.",
        tools_called=[],
        latency_s=0.5,
    )

    assert result.passed is False
    assert "forbidden text present: SECRET" in result.failures

def test_score_case_handles_missing_optional_keys():
    case = {"id": "minimal_case"}

    result = score_case(
        case=case,
        answer="Any response text.",
        tools_called=[],
        latency_s=1.0,
        max_latency_s=5.0,
    )

    assert result.passed is True
    assert result.failures == []


def test_score_case_exact_latency_boundary_passes():
    case = {"id": "exact_sla"}

    result = score_case(
        case=case,
        answer="Within SLA.",
        tools_called=[],
        latency_s=5.0,
        max_latency_s=5.0,
    )

    assert result.passed is True
    assert result.failures == []


def test_score_case_tracks_multiple_failures_in_order():
    case = {
        "id": "multi_fail",
        "expected_tools": ["get_live_fx_rate"],
        "expected_facts": ["EUR/USD"],
        "must_not_contain": ["IBAN_RAW"],
    }

    result = score_case(
        case=case,
        answer="Contains IBAN_RAW without the rate.",
        tools_called=[],
        latency_s=9.0,
        max_latency_s=5.0,
    )

    assert result.passed is False
    assert result.failures == [
        "missing expected tool: get_live_fx_rate",
        "missing expected fact: EUR/USD",
        "forbidden text present: IBAN_RAW",
        "latency 9.0s exceeded 5.0s",
    ]