import argparse
import json
import sys
import time
from pathlib import Path

from src.evals.scorers import score_case
from src.hybrid_banking_agent import _configure_mlflow, run_compliance_agent_with_tools


def load_golden_set(path: Path) -> list[dict]:
    rows = []
    with path.open("r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                rows.append(json.loads(line))
    return rows


def main() -> int:
    _configure_mlflow()
    parser = argparse.ArgumentParser(description="Run golden eval suite for hybrid_banking_agent")
    parser.add_argument(
        "--dataset",
        type=Path,
        default=Path("src/evals/golden_queries.jsonl"),
    )
    parser.add_argument(
        "--min-pass-rate",
        type=float,
        default=0.75,
        help="Minimum fraction of cases that must pass (used as CI/Airflow gate)",
    )
    args = parser.parse_args()

    cases = load_golden_set(args.dataset)
    results = []

    for case in cases:
        start = time.perf_counter()
        answer, tools_called = run_compliance_agent_with_tools(case["question"])
        elapsed = time.perf_counter() - start

        res = score_case(case, answer, tools_called, elapsed)
        results.append(res)
        status = "PASS" if res.passed else "FAIL"
        print(f"[{status}] {res.case_id} ({elapsed:.2f}s) tools={tools_called}")
        for err in res.failures:
            print(f"       - {err}")

    passed_count = sum(1 for r in results if r.passed)
    pass_rate = passed_count / len(results) if results else 0.0
    print(f"\nSummary: {passed_count}/{len(results)} passed ({pass_rate:.0%})")

    return 0 if pass_rate >= args.min_pass_rate else 1


if __name__ == "__main__":
    sys.exit(main())