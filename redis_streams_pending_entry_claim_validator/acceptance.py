"""Assemble and persist the strict acceptance report."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from .chaos import run_chaos_suite
from .performance import run_recovery_benchmark
from .pressure import run_memory_pressure
from .scenario import run_canonical_campaign

DEFAULT_REPORT_NAME = "redis-streams-pending-claim-report.json"


def build_acceptance_report(*, quick: bool = False, profile: str = "standard") -> dict[str, Any]:
    canonical = run_canonical_campaign(profile=profile)
    chaos = run_chaos_suite(cases=4 if quick else 24)
    pressure = run_memory_pressure()
    benchmark = run_recovery_benchmark(iterations=64 if quick else 300)

    gates = dict(canonical["gates"])
    gates.update(
        {
            "chaos_matrix_passed": bool(chaos["all_passed"]),
            "memory_pressure_passed": bool(pressure["all_passed"]),
            "recovery_benchmark_within_deadline": bool(benchmark["within_deadline"]),
        }
    )
    ok = all(bool(value) for value in gates.values())
    return {
        "ok": ok,
        "quick": quick,
        "profile": profile,
        "generated_at_unix_ms": int(time.time() * 1000),
        "task": "redis-streams-pending-entry-claim-validator",
        "gates": gates,
        "summary": {
            "canonical_checks": f"{canonical['passed_check_count']}/{canonical['check_count']}",
            "canonical_rejections": canonical["rejection_count"],
            "chaos_cases": f"{chaos['passed_cases']}/{chaos['case_count']}",
            "chaos_operations": chaos["total_operations"],
            "memory_pressure_cases": f"{pressure['passed_count']}/{pressure['case_count']}",
            "recovery_p99_ms": benchmark["p99_ms"],
            "recovery_max_ms": benchmark["max_ms"],
            "confirmed_loss_count": canonical["metrics"]["confirmed_loss_count"],
            "duplicate_business_commits": canonical["metrics"]["duplicate_successful_business_commits"],
        },
        "canonical": canonical,
        "chaos": chaos,
        "memory_pressure": pressure,
        "recovery_benchmark": benchmark,
    }


def resolve_output_path(output: str | Path | None) -> Path:
    if output is None:
        return Path("artifacts") / DEFAULT_REPORT_NAME
    path = Path(output)
    if str(output).endswith("/") or path.is_dir():
        return path / DEFAULT_REPORT_NAME
    return path


def write_json_report(report: dict[str, Any], output: str | Path | None) -> Path:
    path = resolve_output_path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(report, handle, ensure_ascii=False, indent=2, default=str)
        handle.write("\n")
    return path
