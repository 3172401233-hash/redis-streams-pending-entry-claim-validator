"""Command-line interface for the Redis Streams claim validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from .acceptance import build_acceptance_report, write_json_report
from .chaos import run_chaos_suite
from .legacy import LegacyStreamsCampaign
from .performance import run_recovery_benchmark
from .pressure import run_memory_pressure
from .scenario import run_canonical_campaign


def _print_gates(gates: dict[str, bool]) -> None:
    for name, passed in gates.items():
        print(f"  [{'PASS' if passed else 'FAIL'}] {name}")


def _write_optional(report: dict[str, Any], output: str | None, default_name: str) -> Path | None:
    if not output:
        return None
    path = Path(output)
    if output.endswith("/") or path.is_dir():
        path = path / default_name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2, default=str) + "\n", encoding="utf-8")
    return path


def cmd_demo(_args: argparse.Namespace) -> int:
    report = run_canonical_campaign()
    print("Redis Streams pending-entry claim canonical campaign")
    print(
        f"checks: {report['passed_check_count']}/{report['check_count']} passed; "
        f"rejections: {report['rejection_count']}; overall: {'PASS' if report['ok'] else 'FAIL'}"
    )
    _print_gates(report["gates"])
    metrics = report["metrics"]
    print(
        "metrics: "
        f"valid_acks={metrics['valid_ack_receipts']}, "
        f"business_commits={metrics['business_commits']}, "
        f"confirmed_loss={metrics['confirmed_loss_count']}, "
        f"duplicate_commits={metrics['duplicate_successful_business_commits']}, "
        f"blocked_duplicates={metrics['blocked_duplicate_business_attempts']}, "
        f"recovery_resume_ms={metrics['recovery_resume_latency_ms']}"
    )
    failed = [check for check in report["checks"] if not check["passed"]]
    for check in failed:
        print(f"FAILED {check['id']}: {check['title']}")
    return 0 if report["ok"] else 1


def cmd_acceptance(args: argparse.Namespace) -> int:
    report = build_acceptance_report(quick=args.quick, profile=args.profile)
    path = write_json_report(report, args.output)
    print("Redis Streams pending-entry claim acceptance")
    print(f"profile={report['profile']} quick={report['quick']} overall={'PASS' if report['ok'] else 'FAIL'}")
    _print_gates(report["gates"])
    print(json.dumps(report["summary"], ensure_ascii=False, indent=2))
    print(f"report: {path}")
    return 0 if report["ok"] else 1


def cmd_pressure(args: argparse.Namespace) -> int:
    report = run_memory_pressure()
    path = _write_optional(report, args.output, "memory-pressure-report.json")
    print(
        f"Memory pressure: {report['passed_count']}/{report['case_count']} cases passed; "
        f"all_passed={report['all_passed']}"
    )
    for case in report["cases"]:
        snapshot = case["snapshot"]
        print(
            f"  [{'PASS' if case['passed'] else 'FAIL'}] {case['name']}: "
            f"{snapshot['entries']}/{snapshot['max_entries']} entries, "
            f"{snapshot['accounted_bytes']}/{snapshot['max_bytes']} bytes"
        )
    if path:
        print(f"report: {path}")
    return 0 if report["all_passed"] else 1


def cmd_benchmark(args: argparse.Namespace) -> int:
    report = run_recovery_benchmark(args.iterations)
    path = _write_optional(report, args.output, "recovery-benchmark.json")
    print(
        f"Recovery benchmark: iterations={report['iterations']} "
        f"p50={report['p50_ms']}ms p99={report['p99_ms']}ms max={report['max_ms']}ms "
        f"within_3000ms={report['within_deadline']}"
    )
    if path:
        print(f"report: {path}")
    else:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["within_deadline"] else 1


def cmd_chaos(args: argparse.Namespace) -> int:
    report = run_chaos_suite(cases=args.cases, seed=args.seed)
    path = _write_optional(report, args.output, "chaos-report.json")
    print(
        f"Chaos suite: {report['passed_cases']}/{report['case_count']} passed; "
        f"operations={report['total_operations']}; rejected={report['total_rejected_stale_requests']}; "
        f"violations={report['violation_count']}"
    )
    if path:
        print(f"report: {path}")
    else:
        print(json.dumps({key: value for key, value in report.items() if key != "cases"}, ensure_ascii=False, indent=2))
    return 0 if report["all_passed"] else 1


def cmd_naive(args: argparse.Namespace) -> int:
    report = LegacyStreamsCampaign().run()
    summary = {
        key: report[key]
        for key in (
            "reproduces_incident",
            "violation_count",
            "violation_codes",
            "business_effect_count",
            "duplicate_business_keys",
            "stale_ack_accepted_count",
            "trimmed_pending_ack_count",
            "cross_tenant_misack_count",
        )
    }
    path = _write_optional(report, args.output, "legacy-negative-report.json")
    print(json.dumps(summary, ensure_ascii=False, indent=2))
    if path:
        print(f"full report: {path}")
    return 0 if report["reproduces_incident"] else 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="redis-streams-pending-claim-validator",
        description="Deterministic Redis Streams PEL claim/failover/trim safety validator",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    demo = subparsers.add_parser("demo", help="run the canonical incident campaign")
    demo.set_defaults(func=cmd_demo)

    acceptance = subparsers.add_parser("acceptance", help="run all acceptance gates and write JSON")
    acceptance.add_argument("--quick", action="store_true", help="use a smaller chaos/benchmark profile")
    acceptance.add_argument("--profile", default="standard", choices=("quick", "standard"))
    acceptance.add_argument("--strict", action="store_true", help="fail on any gate or check failure")
    acceptance.add_argument("--output", default=None, help="JSON file or directory")
    acceptance.set_defaults(func=cmd_acceptance)

    pressure = subparsers.add_parser("pressure", help="run bounded-memory rejection cases")
    pressure.add_argument("--output", default=None, help="JSON file or directory")
    pressure.set_defaults(func=cmd_pressure)

    benchmark = subparsers.add_parser("benchmark", help="measure in-process recovery wall time")
    benchmark.add_argument("--iterations", type=int, default=300)
    benchmark.add_argument("--output", default=None, help="JSON file or directory")
    benchmark.set_defaults(func=cmd_benchmark)

    chaos = subparsers.add_parser("chaos", help="run seeded deterministic chaos matrix")
    chaos.add_argument("--cases", type=int, default=24)
    chaos.add_argument("--seed", type=int, default=82549)
    chaos.add_argument("--output", default=None, help="JSON file or directory")
    chaos.set_defaults(func=cmd_chaos)

    naive = subparsers.add_parser("naive", help="run the unsafe identity-only negative control")
    naive.add_argument("--output", default=None, help="JSON file or directory")
    naive.set_defaults(func=cmd_naive)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv if argv is not None else sys.argv[1:])
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
