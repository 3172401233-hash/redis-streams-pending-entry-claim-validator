#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"
PYTHON="${PYTHON:-python3}"

echo "== Python runtime =="
"$PYTHON" --version

echo "== syntax compilation =="
"$PYTHON" -m compileall -q redis_streams_pending_entry_claim_validator tests run_validator.py

echo "== unittest suite =="
"$PYTHON" -m unittest discover -s tests -v

mkdir -p artifacts

echo "== canonical incident demo =="
"$PYTHON" run_validator.py demo | tee artifacts/demo.log

echo "== strict full acceptance =="
"$PYTHON" run_validator.py acceptance \
  --strict \
  --profile standard \
  --output artifacts/redis-streams-pending-claim-report.json \
  | tee artifacts/acceptance.log

echo "== bounded memory pressure =="
"$PYTHON" run_validator.py pressure \
  --output artifacts/memory-pressure-report.json \
  | tee artifacts/memory-pressure.log

echo "== recovery deadline benchmark =="
"$PYTHON" run_validator.py benchmark \
  --iterations 300 \
  --output artifacts/recovery-benchmark.json \
  | tee artifacts/recovery-benchmark.log

echo "== deterministic chaos matrix =="
"$PYTHON" run_validator.py chaos \
  --cases 24 \
  --seed 82549 \
  --output artifacts/chaos-report.json \
  | tee artifacts/chaos.log

echo "== legacy unsafe negative control =="
"$PYTHON" run_validator.py naive \
  --output artifacts/legacy-negative-report.json \
  | tee artifacts/legacy-negative.log

echo "== artifact gate assertions =="
"$PYTHON" - <<'PY'
import json
from pathlib import Path

artifacts = Path("artifacts")
acceptance = json.loads((artifacts / "redis-streams-pending-claim-report.json").read_text(encoding="utf-8"))
pressure = json.loads((artifacts / "memory-pressure-report.json").read_text(encoding="utf-8"))
benchmark = json.loads((artifacts / "recovery-benchmark.json").read_text(encoding="utf-8"))
chaos = json.loads((artifacts / "chaos-report.json").read_text(encoding="utf-8"))
legacy = json.loads((artifacts / "legacy-negative-report.json").read_text(encoding="utf-8"))

assert acceptance["ok"] is True, acceptance["gates"]
assert all(acceptance["gates"].values()), acceptance["gates"]
assert acceptance["summary"]["canonical_checks"] == "51/51"
assert acceptance["summary"]["confirmed_loss_count"] == 0
assert acceptance["summary"]["duplicate_business_commits"] == 0
assert pressure["all_passed"] is True and pressure["passed_count"] == 5
assert benchmark["within_deadline"] is True and benchmark["max_ms"] <= 3000
assert chaos["all_passed"] is True and chaos["violation_count"] == 0
assert legacy["reproduces_incident"] is True
assert legacy["stale_ack_accepted_count"] >= 2
assert legacy["trimmed_pending_ack_count"] == 1
assert legacy["cross_tenant_misack_count"] == 1

summary = {
    "project": "redis-streams-pending-entry-claim-validator",
    "verdict": "PASS" if acceptance["ok"] else "FAIL",
    "ok": acceptance["ok"],
    "gate_total": len(acceptance["gates"]),
    "gate_passed": sum(1 for passed in acceptance["gates"].values() if passed),
    "gate_failed": sum(1 for passed in acceptance["gates"].values() if not passed),
    "failed_gate_ids": [name for name, passed in acceptance["gates"].items() if not passed],
    "canonical_checks": acceptance["summary"]["canonical_checks"],
    "canonical_rejections": acceptance["summary"]["canonical_rejections"],
    "confirmed_message_loss_count": acceptance["summary"]["confirmed_loss_count"],
    "duplicate_business_commit_count": acceptance["summary"]["duplicate_business_commits"],
    "recovery_logical_resume_ms": acceptance["canonical"]["metrics"]["recovery_resume_latency_ms"],
    "recovery_deadline_ms": 3000,
    "recovery_benchmark_p99_ms": benchmark["p99_ms"],
    "recovery_benchmark_max_ms": benchmark["max_ms"],
    "chaos_cases": acceptance["summary"]["chaos_cases"],
    "chaos_operations": acceptance["summary"]["chaos_operations"],
    "memory_pressure_ok": pressure["all_passed"],
    "memory_pressure_cases": pressure["passed_count"],
    "legacy_reproduces_incident": legacy["reproduces_incident"],
    "legacy_violation_codes": legacy["violation_codes"],
    "report_path": "artifacts/redis-streams-pending-claim-report.json",
}
(artifacts / "acceptance-summary.json").write_text(
    json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
)

print("acceptance:", acceptance["summary"])
print("summary:", summary["verdict"], f"{summary['gate_passed']}/{summary['gate_total']} gates")
print(f"pressure: {pressure['passed_count']}/{pressure['case_count']} caps rejected correctly")
print(
    f"benchmark: p99={benchmark['p99_ms']}ms max={benchmark['max_ms']}ms "
    f"deadline={benchmark['deadline_ms']}ms"
)
print(f"chaos: {chaos['passed_cases']}/{chaos['case_count']} cases, {chaos['total_operations']} operations")
print(
    "legacy violations:",
    legacy["violation_codes"],
    f"duplicate_keys={list(legacy['duplicate_business_keys'])}",
)
PY

echo "ALL CHECKS PASSED"
