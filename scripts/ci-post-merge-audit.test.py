#!/usr/bin/env python3
"""Exact comparison, provenance, cancellation and read-only collection controls."""
import copy
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("audit", Path(__file__).with_name("ci-post-merge-audit.py"))
audit = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(audit)


class AuditTests(unittest.TestCase):
    def setUp(self):
        repo = {"full_name": audit.REPO}
        self.pr = {"number": 7, "merged": True, "merged_at": "2026-11-29T10:00:00Z",
                   "head": {"sha": "a" * 40, "repo": repo}, "base": {"ref": "main", "repo": repo},
                   "merge_commit_sha": "b" * 40}
        shared = {"repository": repo, "head_repository": repo, "name": "CI", "path": ".github/workflows/ci.yml",
                  "run_attempt": 1, "workflow_id": 42, "status": "completed", "conclusion": "success"}
        self.pr_run = {**shared, "id": 1, "head_sha": "a" * 40, "event": "pull_request",
                       "created_at": "2026-11-29T08:00:00Z", "updated_at": "2026-11-29T09:00:00Z"}
        self.main_run = {**shared, "id": 2, "head_sha": "b" * 40, "head_branch": "main", "event": "push",
                         "created_at": "2026-11-29T10:00:01Z", "updated_at": "2026-11-29T11:00:00Z"}
        self.selection = {"revision": "c" * 40, "scope": "full", "expensive": True}
        self.tested = {"sha": "c" * 40, "tree": {"sha": "d" * 40},
                       "parents": [{"sha": "e" * 40}, {"sha": "a" * 40}]}
        self.merged = {"sha": "b" * 40, "tree": {"sha": "d" * 40}, "parents": [{"sha": "e" * 40}]}
        names = sorted(audit.REQUIRED)
        jobs = [self.job(self.pr_run, n, i + 1, "skipped" if n == "Version / tag alignment" else "success")
                for i, n in enumerate(names)]
        self.pr_pages = [{"total_count": len(jobs), "jobs": jobs[:4]}, {"total_count": len(jobs), "jobs": jobs[4:]}]
        self.main_pages = [{"total_count": 2, "jobs": [self.job(self.main_run, "Check", 101),
                                                      self.job(self.main_run, "Check quality", 102)]}]

    def job(self, run, name, job_id, conclusion="success"):
        return {"id": job_id, "name": name, "run_id": run["id"], "run_attempt": 1,
                "head_sha": run["head_sha"], "workflow_name": "CI", "status": "completed", "conclusion": conclusion,
                "runner_id": 55, "started_at": "2026-11-29T10:05:00Z", "completed_at": "2026-11-29T10:07:00Z"}

    def compare(self):
        return audit.compare(self.pr, self.pr_run, self.main_run, self.selection,
                             self.tested, self.merged, self.pr_pages, self.main_pages)

    def test_equal_tree_never_authorizes_reuse(self):
        self.assertEqual(self.compare(), {
            "schema_version": 1, "mode": "post_merge_audit", "qualification_reuse_authorized": False,
            "status": "same_tree_different_commit", "reason": "source_comparison_only", "pr": 7,
            "pr_run_id": 1, "main_run_id": 2, "tested_revision": "c" * 40, "merged_revision": "b" * 40,
            "tested_tree": "d" * 40, "merged_tree": "d" * 40, "base_equal": True, "main_conclusion": "success",
            "main_runner_time": {"job_count": 2, "completed_runner_seconds": 240, "cancelled_step_span_seconds": 0,
                                 "unknown_job_ids": [], "observed_runner_seconds_lower_bound": 240},
        })

    def test_base_advanced_and_red_main(self):
        self.merged.update(tree={"sha": "f" * 40}, parents=[{"sha": "1" * 40}])
        self.main_run["conclusion"] = "failure"
        result = self.compare()
        self.assertEqual((result["status"], result["base_equal"], result["main_conclusion"]),
                         ("different_tree", False, "failure"))
        self.assertFalse(result["qualification_reuse_authorized"])

    def test_exact_commit_and_inconsistent_commit_response(self):
        self.selection["revision"] = self.pr["merge_commit_sha"]
        self.tested["sha"] = self.pr["merge_commit_sha"]
        self.merged = copy.deepcopy(self.tested)
        self.assertEqual(self.compare()["status"], "same_commit")
        self.merged["tree"]["sha"] = "f" * 40
        self.assertEqual(self.compare()["reason"], "inconsistent_same_commit")

    def test_reject_stale_head_wrong_revision_and_rerun(self):
        for obj, key, value, reason in (
            (self.pr_run, "head_sha", "9" * 40, "unexpected_run_identity_or_status"),
            (self.pr_run, "run_attempt", 2, "unsupported_run_attempt"),
            (self.main_run, "run_attempt", 2, "unsupported_run_attempt"),
            (self.main_run, "head_branch", "other", "unexpected_main_workflow"),
            (self.selection, "revision", "9" * 40, "commit_response_mismatch"),
            (self.pr_run, "updated_at", "2026-11-29T10:01:00Z", "invalid_merge_run_chronology"),
        ):
            with self.subTest(key=key, value=value), patch.dict(obj, {key: value}):
                result = self.compare()
                self.assertEqual((result["status"], result["reason"]), ("inconclusive", reason))
                self.assertFalse(result["qualification_reuse_authorized"])

    def test_not_full_or_green(self):
        for obj, mutation, reason in (
            (self.selection, {"scope": "prose", "expensive": False}, "pr_not_full_qualification"),
            (self.selection, {"deferred": True}, "pr_not_full_qualification"),
            (self.pr_run, {"conclusion": "failure"}, "no_completed_green_pr_or_main_observation"),
            (self.pr_pages[0]["jobs"][0], {"conclusion": "failure"}, "pr_not_complete_full_green"),
        ):
            with self.subTest(mutation=mutation), patch.dict(obj, mutation):
                self.assertEqual(self.compare()["reason"], reason)

    def test_complete_pages_and_attempt_binding(self):
        extra = self.pr_pages.pop()
        self.assertEqual(self.compare()["reason"], "incomplete_or_duplicate_jobs")
        self.pr_pages.append(extra)
        job = self.main_pages[0]["jobs"][0]
        with patch.dict(job, {"run_id": 9}):
            self.assertEqual(self.compare()["reason"], "mixed_or_unfinished_jobs")
        self.tested["parents"][1]["sha"] = "9" * 40
        self.assertEqual(self.compare()["reason"], "not_tested_pr_merge_candidate")

    def test_cancelled_placeholder_is_not_runner_time(self):
        real = self.job(self.main_run, "real", 201, "cancelled")
        real["steps"] = [{"status": "completed", "conclusion": "success", "started_at": "2026-11-29T10:05:10Z",
                          "completed_at": "2026-11-29T10:05:20Z"},
                         {"status": "completed", "conclusion": "cancelled", "started_at": "2026-11-29T10:05:21Z",
                          "completed_at": "2026-11-29T10:06:10Z"},
                         {"status": "completed", "conclusion": "skipped", "started_at": "2026-11-29T10:07:00Z",
                          "completed_at": "2026-11-29T10:07:00Z"}]
        placeholder = self.job(self.main_run, "queued", 202, "cancelled")
        placeholder["runner_id"] = 0
        absent_steps = self.job(self.main_run, "no steps", 203, "cancelled")
        self.assertEqual(audit.occupancy([real, placeholder, absent_steps]), {
            "job_count": 3, "completed_runner_seconds": 0, "cancelled_step_span_seconds": 60,
            "unknown_job_ids": [202, 203], "observed_runner_seconds_lower_bound": 60})
        self.assertIsNone(audit.occupancy([])["observed_runner_seconds_lower_bound"])

    def test_read_only_collector_and_replay(self):
        responses = {"pulls/7": self.pr, "actions/runs/1": self.pr_run, "actions/runs/2": self.main_run,
                     "actions/runs/1/attempts/1/jobs?per_page=100": self.pr_pages,
                     "actions/runs/2/attempts/1/jobs?per_page=100": self.main_pages,
                     "git/commits/" + "c" * 40: self.tested, "git/commits/" + "b" * 40: self.merged}

        def gh(*args):
            if args[0] == "api":
                path = args[1].removeprefix(f"repos/{audit.REPO}/")
                self.assertEqual(args[2:], ("--paginate", "--slurp") if "jobs?" in path else ())
                return json.dumps(responses[path]).encode()
            self.assertEqual(args[:-1], ("run", "download", "1", "--repo", audit.REPO, "--name", "ci-selection", "--dir"))
            (Path(args[-1]) / "ci-selection.json").write_text(json.dumps(self.selection))
            return b""

        with tempfile.TemporaryDirectory() as directory, patch.object(audit, "gh", side_effect=gh) as calls:
            bundle = Path(directory) / "bundle"
            audit.collect(7, 1, 2, bundle)
            self.assertEqual(calls.call_count, 10)
            self.assertEqual(audit.audit_bundle(bundle), self.compare())
            with self.assertRaises(FileExistsError):
                audit.collect(7, 1, 2, bundle)
            (bundle / "collection.json").unlink()
            self.assertEqual(audit.audit_bundle(bundle)["reason"], "incomplete_collection")

    def test_missing_or_malformed_bundle(self):
        with tempfile.TemporaryDirectory() as directory:
            bundle = Path(directory)
            self.assertEqual(audit.audit_bundle(bundle)["status"], "inconclusive")
            (bundle / "pr.json").write_text("broken")
            self.assertEqual(audit.audit_bundle(bundle)["status"], "inconclusive")


if __name__ == "__main__":
    unittest.main()
