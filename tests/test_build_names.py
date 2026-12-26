import sqlite3
import unittest

from analysis.report import Report
from collector.build_db import SCHEMA


class BuildNameTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript(SCHEMA)
        self.report = Report(self.db)

    def build(self, number, name, result, trigger="pr", ahead=0):
        at = f"2026-12-01T00:0{number}:00Z"
        self.db.execute("""INSERT INTO runs
            (repo,run_id,workflow,trigger,pr,created_at,merge_base,patch_fingerprint,conclusion,ahead_failed)
            VALUES ('TauCeti',?,'.github/workflows/pr-build.yml',?,42,?,?,'same',?,?)""",
            (number, trigger, at, str(number), result, ahead))
        self.db.execute("""INSERT INTO jobs (repo,run_id,job_id,name,conclusion,created_at,run_s)
            VALUES ('TauCeti',?,?,?,?,?,120)""", (number, number, name, result, at))

    def test_mixed_pr_history_and_unrelated_callers(self):
        self.build(1, "sandboxed-build", "success")
        self.build(2, "pr-build / sandboxed-build", "failure")
        self.build(3, "other / sandboxed-build", "failure")
        self.build(4, "pr-build / sandboxed-build-extra", "success")
        self.db.execute("INSERT INTO main_commits(sha,committed_at) SELECT merge_base,created_at FROM runs")
        self.assertEqual(self.report.failure_rates(), 0.5)
        self.report.rebase_risk()
        text = "".join(self.report.parts)
        self.assertIn("PR builds that finished: 2. Failure rate: 50.0%", text)
        self.assertIn("| 1–10 | 100.0%", text)

    def test_missing_and_zero_failure_rates_are_distinct(self):
        self.assertIsNone(self.report.failure_rates())
        self.build(1, "pr-build / sandboxed-build", "success")
        self.assertEqual(self.report.failure_rates(), 0.0)

    def test_prefixed_queue_cost_duration_and_pr_steps(self):
        self.build(1, "pr-build / sandboxed-build", "failure", "merge_queue", ahead=1)
        self.build(2, "pr-build / sandboxed-build", "success", "merge_queue")
        self.build(3, "pr-build / sandboxed-build", "success")
        self.db.execute("INSERT INTO steps(job_id,n,name,run_s) VALUES (3,1,'Checkout',30),(3,2,'Build exact candidate',90)")
        self.assertEqual(self.report.queue()["build_min"], [2])
        self.report.batched_pr_builds(0.1)
        text = "".join(self.report.parts)
        self.assertIn("2 Namespace build-minutes", text)
        self.assertIn("25% of a PR build's time", text)
