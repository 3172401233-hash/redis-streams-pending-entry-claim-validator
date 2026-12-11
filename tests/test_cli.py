import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class CliTests(unittest.TestCase):
    def run_cli(self, *args: str, timeout: int = 120) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, str(ROOT / "run_validator.py"), *args],
            cwd=ROOT,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def test_demo_command_passes(self):
        process = self.run_cli("demo")
        self.assertEqual(process.returncode, 0, process.stderr + process.stdout)
        self.assertIn("overall: PASS", process.stdout)

    def test_quick_acceptance_writes_valid_report(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            process = self.run_cli(
                "acceptance", "--quick", "--strict", "--output", str(output)
            )
            self.assertEqual(process.returncode, 0, process.stderr + process.stdout)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["ok"])
            self.assertEqual(report["summary"]["canonical_checks"], "51/51")

    def test_pressure_command_writes_report(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "pressure.json"
            process = self.run_cli("pressure", "--output", str(output))
            self.assertEqual(process.returncode, 0, process.stderr + process.stdout)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["all_passed"])
            self.assertEqual(report["passed_count"], 5)

    def test_naive_command_reproduces_failure(self):
        process = self.run_cli("naive")
        self.assertEqual(process.returncode, 0, process.stderr + process.stdout)
        payload = json.loads(process.stdout)
        self.assertTrue(payload["reproduces_incident"])
        self.assertGreaterEqual(payload["stale_ack_accepted_count"], 2)


if __name__ == "__main__":
    unittest.main()
