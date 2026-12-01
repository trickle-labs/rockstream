#!/usr/bin/env python3
"""Exact observation and negative controls for shadow comparison, without network access."""
import copy
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("compare", Path(__file__).with_name("ci-impact-compare.py"))
ci = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(ci)


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.run = {"id": 7, "run_attempt": 1, "repository": {"full_name": ci.REPO},
                    "event": "pull_request", "name": "CI", "path": ".github/workflows/ci.yml",
                    "status": "completed", "conclusion": "success", "head_sha": "a" * 40}
        identity = {"repository": ci.REPO, "run_id": "7", "run_attempt": "1"}
        self.selection = {"revision": "b" * 40, "scope": "full", "expensive": True}
        self.candidates = {"pr-ops", "pr-crates"}
        self.shadow = {**identity, "schema_version": 2, "mode": "shadow", "qualification_changed": False,
                       "all_non_accounting_checks_retained": True, "event": "pull_request",
                       "status": "modeled", "head_revision": self.run["head_sha"], "revision": "b" * 40,
                       "base": "c" * 40, "policy_sha256": "d" * 64, "all_accounted_pr_jobs": sorted(ci.JOBS),
                       "graph_selected_pr_jobs": sorted(set(ci.JOBS) - self.candidates - {"pr-storage-sql"}),
                       "graph_unaffected_pr_jobs": sorted(self.candidates | {"pr-storage-sql"}),
                       "review_candidate_pr_jobs": sorted(self.candidates),
                       "hypothetical_retained_pr_jobs": sorted(set(ci.JOBS) - self.candidates),
                       "expected_pr_targets": {}, "review_candidate_target_ids": {}, "known_limitations": {}}
        self.reports = {}
        for job in ci.JOBS:
            pkg = job.removeprefix("pr-")
            target = {"package": pkg, "kind": "test", "name": "regression", "features": ["fixture"],
                      "services": ["docker"], "status": "passed", "tests": [
                          {"id": f"{pkg}::test/regression::case", "outcome": "passed", "reason": None}]}
            key = f"{pkg}/test:regression"
            self.shadow["expected_pr_targets"][job] = {key: {"features": ["fixture"], "services": ["docker"]}}
            if job in self.candidates:
                self.shadow["review_candidate_target_ids"][job] = [key]
            self.reports[job] = {**identity, "schema_version": 1, "tier": "pull_request", "job": job,
                                 "revision": "b" * 40, "policy_sha256": "d" * 64, "targets": [target],
                                 "status": "passed", "errors": [],
                                 "counts": {k: int(k == "passed") for k in ci.OUTCOMES}}
        names = sorted(ci.REQUIRED | {name for name, _ in ci.JOBS.values()})
        jobs = [{"id": i + 1, "name": name, "run_id": 7, "run_attempt": 1, "head_sha": "a" * 40,
                 "workflow_name": "CI", "status": "completed",
                 "conclusion": "skipped" if name == "Version / tag alignment" else "success",
                 "created_at": "2026-11-29T19:00:00Z", "started_at": "2026-11-29T19:02:00Z",
                 "completed_at": "2026-11-29T19:05:00Z"} for i, name in enumerate(names)]
        self.pages = [{"total_count": len(jobs), "jobs": jobs[:8]},
                      {"total_count": len(jobs), "jobs": jobs[8:]}]

    def compare(self):
        return ci.compare(self.run, self.pages, self.shadow, self.selection, self.reports)

    def job(self, job):
        return next(j for page in self.pages for j in page["jobs"] if j["name"] == ci.JOBS[job][0])

    def assert_inconclusive(self, result):
        self.assertEqual(result["status"], "inconclusive")
        self.assertIsNone(result["candidate_runner_seconds"])
        self.assertIsNone(result["full_runner_seconds"])
        self.assertEqual(result["qualification_changed"], False)

    def test_exact_green_observation_and_timing(self):
        result = self.compare()
        expected_full = (sum(len(p["jobs"]) for p in self.pages) - 1) * 180
        self.assertEqual(result["status"], "observed_green")
        self.assertEqual(result["full_runner_seconds"], expected_full)
        self.assertEqual(result["candidate_runner_seconds"], 360)
        self.assertEqual(result["candidate_runner_fraction"], 360 / expected_full)
        self.assertEqual(result["counterexample_jobs"], [])
        self.assertEqual(set(result["jobs"]), set(ci.JOBS))
        self.assertEqual(result["jobs"]["pr-storage-sql"]["review_candidate"], False)
        self.assertEqual(result["jobs"]["pr-ops"]["case_counts"], self.reports["pr-ops"]["counts"])

    def test_counterexample_even_if_another_artifact_is_missing(self):
        self.run["conclusion"] = "failure"
        self.job("pr-ops")["conclusion"] = "failure"
        report = self.reports["pr-ops"]
        case = report["targets"][0]["tests"][0]
        case.update(outcome="failed", reason="private captured text")
        report["targets"][0]["status"] = "failed"
        report.update(status="failed", errors=["private error"])
        report["counts"].update(passed=0, failed=1)
        del self.reports["pr-ha"]
        result = self.compare()
        self.assertEqual((result["status"], result["counterexample_jobs"]), ("counterexample", ["pr-ops"]))
        self.assertEqual(result["jobs"]["pr-ops"]["failed_case_ids"], [case["id"]])
        self.assertIsNone(result["candidate_runner_seconds"])
        self.assertNotIn("private", json.dumps(result))

    def test_red_job_with_passing_accounting_is_not_called_a_test_failure(self):
        self.run["conclusion"] = "failure"
        self.job("pr-ops")["conclusion"] = "failure"
        result = self.compare()
        self.assertEqual(result["counterexample_jobs"], ["pr-ops"])
        self.assertEqual(result["jobs"]["pr-ops"]["failed_case_ids"], [])
        self.assertIsNone(result["candidate_runner_seconds"])

    def test_missing_cancelled_and_malformed_artifacts(self):
        original = copy.deepcopy(self.reports)
        for mutation in (None, {"revision": "e" * 40}, {"run_attempt": "2"}, {"run_id": "8"},
                         {"policy_sha256": "e" * 64}, {"repository": "other/repo"}, {"targets": []},
                         {"counts": {}}, {"errors": ["error"]}):
            self.reports = copy.deepcopy(original)
            if mutation is None:
                del self.reports["pr-ops"]
            else:
                self.reports["pr-ops"].update(mutation)
            with self.subTest(mutation=mutation):
                self.assert_inconclusive(self.compare())
        self.reports = original
        self.job("pr-ops")["conclusion"] = "cancelled"
        self.assert_inconclusive(self.compare())

    def test_feature_service_case_and_target_identity(self):
        original = copy.deepcopy(self.reports)
        for key, value in (("features", []), ("services", []), ("name", "wrong"), ("tests", [])):
            self.reports = copy.deepcopy(original)
            self.reports["pr-ops"]["targets"][0][key] = value
            with self.subTest(key=key):
                self.assert_inconclusive(self.compare())
        self.reports = copy.deepcopy(original)
        self.reports["pr-ops"]["targets"][0]["tests"][0]["id"] = "other::test/regression::case"
        self.assert_inconclusive(self.compare())
        self.reports = copy.deepcopy(original)
        cases = self.reports["pr-ops"]["targets"][0]["tests"]
        cases.append(copy.deepcopy(cases[0]))
        self.reports["pr-ops"]["counts"]["passed"] = 2
        self.assert_inconclusive(self.compare())

    def test_declared_limitations_not_credited_as_passes(self):
        report = self.reports["pr-ops"]
        cid = "ops::test/regression::ignored"
        report["targets"][0]["tests"].append({"id": cid, "outcome": "limitation", "reason": "known"})
        report["counts"]["limitation"] = 1
        report["status"] = "passed_with_limitations"
        self.assert_inconclusive(self.compare())
        self.shadow["known_limitations"][cid] = "known"
        result = self.compare()
        self.assertEqual(result["status"], "observed_green")
        self.assertEqual(result["jobs"]["pr-ops"]["limitation_case_ids"], [cid])
        self.assertEqual(result["jobs"]["pr-ops"]["case_counts"]["passed"], 1)

    def test_invalid_run_or_incomplete_pages(self):
        original = copy.deepcopy(self.run)
        for key, value in (("run_attempt", 2), ("status", "in_progress"), ("event", "push"),
                           ("head_sha", "e" * 40), ("id", 8)):
            self.run = {**original, key: value}
            with self.subTest(key=key):
                self.assert_inconclusive(self.compare())
        self.run = original
        self.pages.pop()
        self.assert_inconclusive(self.compare())

    def test_wrong_job_attempt_missing_timing_and_wrong_selection(self):
        job = self.job("pr-ops")
        job["run_attempt"] = 2
        self.assert_inconclusive(self.compare())
        job["run_attempt"] = 1
        job["completed_at"] = None
        self.assert_inconclusive(self.compare())
        job["completed_at"] = "2026-11-29T19:05:00Z"
        self.selection["revision"] = "a" * 40
        self.assert_inconclusive(self.compare())
        self.selection["revision"] = "b" * 40
        self.selection["deferred"] = True
        self.assert_inconclusive(self.compare())

    def test_protected_job_and_fallback(self):
        self.shadow["review_candidate_pr_jobs"].append("pr-storage-sql")
        self.assert_inconclusive(self.compare())
        self.shadow.update(status="full_fallback", review_candidate_pr_jobs=[], review_candidate_target_ids={})
        result = self.compare()
        self.assertEqual(result["status"], "no_proposal")
        self.assertIsNone(result["candidate_runner_seconds"])

    def test_offline_bundle_and_read_only_collection(self):
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory) / "bundle"
            fixtures = {"ci-impact-shadow": ("ci-impact-shadow.json", self.shadow),
                        "ci-selection": ("ci-selection.json", self.selection)}
            fixtures.update({f"ci-test-accounting-{suffix}": (f"{job}.json", self.reports[job])
                             for job, (_, suffix) in ci.JOBS.items()})

            def gh(*args):
                if args[:1] == ("api",):
                    if args[1].endswith("/runs/7"):
                        return json.dumps(self.run).encode()
                    self.assertEqual(args[1:], (f"repos/{ci.REPO}/actions/runs/7/attempts/1/jobs?per_page=100",
                                                "--paginate", "--slurp"))
                    return json.dumps(self.pages).encode()
                self.assertEqual(args[:5], ("run", "download", "7", "--repo", ci.REPO))
                self.assertEqual((args[5], args[7]), ("--name", "--dir"))
                filename, content = fixtures[args[6]]
                (Path(args[8]) / filename).write_text(json.dumps(content))
                return b""

            with patch.object(ci, "gh", side_effect=gh) as calls:
                ci.collect(7, bundle)
                self.assertEqual(calls.call_count, 2 + len(fixtures))
            self.assertEqual(ci.compare_bundle(bundle), self.compare())
            with self.assertRaises(FileExistsError):
                ci.collect(7, bundle)
            (bundle / "pr-ops.json").unlink()
            self.assert_inconclusive(ci.compare_bundle(bundle))

    def test_incomplete_or_corrupt_bundle(self):
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            self.assert_inconclusive(ci.compare_bundle(bundle))
            (bundle / "run.json").write_text("not json")
            self.assert_inconclusive(ci.compare_bundle(bundle))
            (bundle / "run.json").write_text("[1]")
            self.assert_inconclusive(ci.compare_bundle(bundle))


if __name__ == "__main__":
    unittest.main()
