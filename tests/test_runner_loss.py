import datetime as dt
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from analysis import runner_loss as loss

HOST = "1234abcd9876"
HIT = dict(annotation_level="failure", path=".github", start_line=1, end_line=1,
           message=loss.MESSAGE)


def job(i, seconds=0, **changes):
    end = dt.datetime(2026, 12, 1, tzinfo=dt.timezone.utc) + dt.timedelta(seconds=seconds)
    row = dict(id=i, run_id=11, name="pr-build / sandboxed-build", status="completed",
               workflow_name="pr-build pr=18 head=" + "a" * 40,
               url=f"{loss.API}/actions/jobs/{i}", run_url=f"{loss.API}/actions/runs/11",
               runner_name=f"fleet-{HOST}-{i:016x}", conclusion="failure",
               started_at=(end - dt.timedelta(seconds=12)).isoformat(), completed_at=end.isoformat(),
               check_run_url=f"{loss.API}/check-runs/{i+100}")
    return {**row, **changes}


class RunnerLossTests(unittest.TestCase):
    def setUp(self):
        self.cache = {str(i + 100): [HIT] for i in range(1, 10)}

    def test_slide_past_isolated_loss_and_include_exact_boundary(self):
        jobs = [job(1), job(2, 119), job(3, 121), job(4, 239, workflow_name="pr-build 23"),
                job(5, 240), job(6, 241), job(7, 242), job(8, 243, conclusion="cancelled")]
        report = loss.report(reversed(jobs + jobs), self.cache)
        host = report["hosts"][HOST]
        self.assertEqual(host["observed_completed"], 8)
        self.assertEqual(host["affected_prs"], 2)
        self.assertEqual(host["elapsed_runner_seconds"], 84)
        self.assertEqual([b["jobs"] for b in host["bursts"]], [[2, 3, 4], [5, 6, 7]])
        self.assertEqual(host["bursts"][0]["prs"], [18, 23])

    def test_separate_instances_hosts_and_attempts(self):
        other = "fleet-aaaaaaaaaaaa-1111111111111111"
        jobs = [job(1), job(2, runner_name=job(1)["runner_name"]), job(3), job(4, runner_name=other),
                job(5, completed_at="missing"), job(6, started_at=None, name="sandboxed-build"),
                job(7, workflow_name="bors branch=staging"), job(8, url="foreign")]
        report = loss.report(jobs, self.cache)
        self.assertEqual(report["ignored_rows"], 3)
        host = report["hosts"][HOST]
        self.assertEqual(host["disconnects"], 4)
        self.assertEqual(host["timed_jobs"], 3)
        self.assertEqual(host["bursts"][0]["jobs"], [1, 2, 3, 6])
        self.assertFalse(report["hosts"]["aaaaaaaaaaaa"]["bursts"])

    def test_disagreeing_duplicates_and_reused_checks(self):
        jobs = [job(1), job(1, conclusion="success"), job(2), job(3, check_run_url=job(2)["check_run_url"])]
        r = loss.report(jobs, self.cache)
        self.assertEqual(r["conflicting_jobs"], 1)
        self.assertEqual(r["hosts"][HOST]["unknown_evidence"], 2)

    def test_discarded_conflict_cannot_lend_its_check_to_another_job(self):
        mismatched = [job(1, runner_name="other", check_run_url=job(2)["check_run_url"]), job(2)]
        self.assertEqual(loss.report(mismatched, self.cache)["hosts"][HOST]["unknown_evidence"], 1)
        for conflict in [job(1, conclusion="success"), job(1, run_attempt=2), job(1, runner_name="other"),
                         job(1, workflow_name="pr-build pr=18 head=" + "b" * 40)]:
            rows = [job(1), conflict, job(2, check_run_url=job(1)["check_run_url"]), job(3), job(4)]
            for snapshots in (rows, reversed(rows)):
                result = loss.report(snapshots, self.cache)
                self.assertEqual(result["conflicting_jobs"], 1)
                self.assertEqual(result["hosts"][HOST]["unknown_evidence"], 1)
                self.assertEqual(result["hosts"][HOST]["bursts"], [])

    def test_exact_annotation_no_excerpt_or_incomplete_page_guesses(self):
        for altered in [dict(path="Main.lean"), dict(message=loss.MESSAGE + " log"),
                        dict(start_line=2, end_line=2), dict(annotation_level="warning")]:
            self.assertIs(loss.evidence([{**HIT, **altered}]), False)
        negative = {**HIT, "message": "different failure"}
        for incomplete in [None, "bad", [None], [{}], [{**HIT, "start_line": True}], [negative] * 100]:
            self.assertIsNone(loss.evidence(incomplete))
        self.assertTrue(loss.evidence([negative] * 99 + [HIT]))

    def test_host_overlap_and_later_success_use_strict_boundaries(self):
        jobs = [job(1), job(2, 1), job(3, 2), job(4, 2, conclusion="success"),
                job(5, 12, conclusion="success"), job(6, 13, conclusion="success"),
                job(7, 4, conclusion="success", runner_name="fleet-aaaaaaaaaaaa-1111111111111111"),
                job(8, 21, started_at=None), job(9, -1, conclusion="success"), None, []]
        result = loss.report(reversed(jobs), self.cache)
        self.assertEqual(result["ignored_rows"], 2)
        burst = result["hosts"][HOST]["bursts"][0]
        self.assertEqual(burst["observed_concurrent_at_first"], 4)
        self.assertIsNone(burst["next_host_success"])
        jobs.pop(7)
        burst = loss.report(reversed(jobs), self.cache)["hosts"][HOST]["bursts"][0]
        self.assertEqual(burst["next_host_success"]["job"], 5)

    @patch("analysis.runner_loss.lookup", return_value=None)
    def test_offline_default_budget_and_invalid_urls(self, lookup):
        jobs = [job(1, check_run_url="https://attacker.example/check-runs/1"),
                job(2, check_run_url=loss.API + "/check-runs/1?query"), job(3), job(4),
                job(5, conclusion="success")]
        self.assertEqual(loss.report(jobs, {})["hosts"][HOST]["unknown_evidence"], 4)
        lookup.assert_not_called()
        result = loss.report(jobs, {}, max_lookups=1)
        lookup.assert_called_once_with("103")
        self.assertEqual(result["lookups"], 1)
        self.assertEqual(result["hosts"][HOST]["unknown_evidence"], 4)

    def test_single_and_paginated_jobs(self):
        with tempfile.TemporaryDirectory() as tmp:
            a, b = Path(tmp) / "one.json", Path(tmp) / "many.json"
            a.write_text(json.dumps({"jobs": [job(1)]}), encoding="utf-8-sig")
            b.write_text(json.dumps([{"jobs": [job(2)]}, {"jobs": [job(3)]}]), encoding="utf8")
            self.assertEqual(list(loss.pages([a, b])), [job(1), job(2), job(3)])
