#!/usr/bin/env python3
"""Negative controls for the advisory impact model and its exact Git inputs."""
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("impact", Path(__file__).with_name("ci-impact-shadow.py"))
impact = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(impact)


class ImpactTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.names = ("core", "ops", "cli", "other", "gateway")
        for name in self.names:
            path = self.root / "crates" / name / "src/lib.rs"
            path.parent.mkdir(parents=True)
            path.write_text("// fixture\n")
        self.jobs = {
            "pr-storage-sql": ["core/lib:core"],
            "pr-ops": ["ops/test:ops"],
            "pr-workspace": ["cli/test:cli"],
            "pr-crates": ["other/lib:other"],
            "pr-gateway": ["gateway/test:gateway"],
        }
        self.metadata = {"version": 1, "workspace_root": str(self.root),
                         "workspace_members": list(self.names), "packages": [
            {"id": name, "name": name, "manifest_path": str(self.root / "crates" / name / "Cargo.toml"),
             "dependencies": []} for name in self.names]}
        self.edge("ops", "core", optional=True, rename="alias", target="cfg(unix)")
        self.edge("cli", "ops", kind="build")
        self.edge("ops", "cli", kind="dev")  # Cargo dev-dependency cycle
        self.metadata["packages"][0]["dependencies"].append(
            {"name": "serde", "path": None, "source": "registry+https://example.invalid"})

    def edge(self, consumer, provider, **attrs):
        pkg = next(p for p in self.metadata["packages"] if p["name"] == consumer)
        pkg["dependencies"].append({"name": provider, "path": str(self.root / "crates" / provider),
                                    "source": None, **attrs})

    def analyze(self, changes=None):
        return impact.analyze(self.root, changes if changes is not None else [("M", "crates/core/src/lib.rs")],
                              self.metadata, self.jobs)

    def test_exact_transitive_impact_and_contract_hold(self):
        self.assertEqual(self.analyze(), {
            "status": "modeled", "reason": "declared_cargo_graph_only",
            "changed_packages": ["core"], "affected_packages": ["cli", "core", "ops"],
            "reverse_dependencies": {"cli": ["ops"], "core": ["ops"], "gateway": [],
                                     "ops": ["cli"], "other": []},
            "graph_selected_pr_jobs": ["pr-ops", "pr-storage-sql", "pr-workspace"],
            "graph_unaffected_pr_jobs": ["pr-crates", "pr-gateway"],
            "review_candidate_pr_jobs": ["pr-crates"],
            "review_candidate_target_ids": {"pr-crates": ["other/lib:other"]},
            "hypothetical_retained_pr_jobs": ["pr-gateway", "pr-ops", "pr-storage-sql", "pr-workspace"],
        })

    def test_multiple_changes_and_job_wide_target_ownership(self):
        self.jobs["pr-crates"].append("core/test:second_owner")
        report = self.analyze([("A", "crates/core/src/lib.rs"), ("M", "crates/gateway/src/lib.rs")])
        self.assertEqual(report["changed_packages"], ["core", "gateway"])
        self.assertEqual(report["affected_packages"], ["cli", "core", "gateway", "ops"])
        self.assertEqual(report["graph_selected_pr_jobs"], sorted(self.jobs))
        self.assertEqual(report["review_candidate_target_ids"], {})

    def test_global_unknown_and_deleted_paths_fall_back(self):
        cases = [
            ("M", "Cargo.lock", "global_or_unmodelled_path"),
            ("M", "crates/core/Cargo.toml", "global_or_unmodelled_path"),
            ("M", "crates/core/build.rs", "global_or_unmodelled_path"),
            ("M", "crates/core/tests/fixture.json", "global_or_unmodelled_path"),
            ("M", "contracts/contract.toml", "global_or_unmodelled_path"),
            ("M", "formal/verus/proof.rs", "global_or_unmodelled_path"),
            ("M", ".github/workflows/ci.yml", "global_or_unmodelled_path"),
            ("M", "crates/unknown/src/lib.rs", "unmodelled_package_or_file"),
            ("D", "crates/core/src/lib.rs", "deletion_or_nonstandard_change"),
            ("T", "crates/core/src/lib.rs", "deletion_or_nonstandard_change"),
            ("M", "crates/core/src/../src/lib.rs", "invalid_diff_path"),
            ("M", "crates/core/src/new\nline.rs", "invalid_diff_path"),
        ]
        for status, path, reason in cases:
            with self.subTest(path=path, status=status):
                with self.assertRaisesRegex(impact.FullFallback, f"^{reason}$"):
                    self.analyze([(status, path)])
        with self.assertRaisesRegex(impact.FullFallback, "^empty_or_incomplete_diff$"):
            self.analyze([])
        (self.root / "crates/core/src/link.rs").symlink_to(self.root / "crates/core/src/lib.rs")
        with self.assertRaisesRegex(impact.FullFallback, "^unmodelled_package_or_file$"):
            self.analyze([("M", "crates/core/src/link.rs")])

    def test_incomplete_metadata_and_unknown_local_dependencies(self):
        self.metadata["workspace_members"].append("missing")
        with self.assertRaisesRegex(impact.FullFallback, "^incomplete_workspace_members$"):
            self.analyze()
        self.metadata["workspace_members"].pop()
        self.edge("cli", "missing")
        with self.assertRaisesRegex(impact.FullFallback, "^unmodelled_local_dependency$"):
            self.analyze()
        self.metadata["packages"][2]["dependencies"].pop()
        self.metadata["packages"][2]["dependencies"].append({"name": "core", "path": None, "source": "registry+fake"})
        with self.assertRaisesRegex(impact.FullFallback, "^unresolved_local_dependency$"):
            self.analyze()

    def test_invalid_ownership_falls_back(self):
        self.jobs["pr-crates"] = []
        with self.assertRaisesRegex(impact.FullFallback, "^missing_pr_target_ownership$"):
            self.analyze()
        self.jobs["pr-crates"] = ["missing/lib:unknown"]
        with self.assertRaisesRegex(impact.FullFallback, "^unknown_target_package$"):
            self.analyze()

    def test_real_git_diff_rename_and_dirty_checkout(self):
        def git(*args):
            return subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                                   "-c", "commit.gpgsign=false", *args], cwd=self.root, check=True,
                                  capture_output=True, text=True).stdout.strip()
        git("init", "-q")
        git("add", ".")
        git("commit", "-qm", "base")
        base = git("rev-parse", "HEAD")
        (self.root / "crates/core/src/lib.rs").write_text("// changed\n")
        git("add", ".")
        git("commit", "-qm", "modify")
        head = git("rev-parse", "HEAD")
        self.assertEqual(impact.candidate_changes(self.root, base, head), [("M", "crates/core/src/lib.rs")])
        git("mv", "crates/core/src/lib.rs", "crates/core/src/moved.rs")
        git("commit", "-qm", "rename")
        renamed = git("rev-parse", "HEAD")
        changes = impact.candidate_changes(self.root, head, renamed)
        self.assertEqual(changes, [("D", "crates/core/src/lib.rs"), ("A", "crates/core/src/moved.rs")])
        with self.assertRaisesRegex(impact.FullFallback, "^deletion_or_nonstandard_change$"):
            self.analyze(changes)
        (self.root / "extra.txt").write_text("dirty")
        with self.assertRaisesRegex(impact.FullFallback, "^dirty_checkout$"):
            impact.candidate_changes(self.root, head, renamed)
        with self.assertRaisesRegex(impact.FullFallback, "^checkout_revision_mismatch$"):
            impact.candidate_changes(self.root, base, head)
        with self.assertRaisesRegex(impact.FullFallback, "^invalid_revision_identity$"):
            impact.candidate_changes(self.root, "--bad", renamed)

    def test_report_fallback_cannot_propose_deferrals(self):
        scripts = self.root / "scripts"
        scripts.mkdir()
        (scripts / "ci-test-matrix.json").write_text(json.dumps({"jobs": {
            job: {"tier": "pull_request"} for job in self.jobs}}))
        out = self.root / "report.json"
        with patch.object(impact, "ROOT", self.root), patch.object(
                impact, "candidate_changes", side_effect=impact.FullFallback("dirty_checkout")):
            impact.run_report("base", "candidate", out, "pull_request")
        report = json.loads(out.read_text())
        self.assertEqual(report["qualification_changed"], False)
        self.assertEqual(report["all_non_accounting_checks_retained"], True)
        self.assertEqual(report["status"], "full_fallback")
        self.assertEqual(report["reason"], "dirty_checkout")
        self.assertEqual(report["hypothetical_retained_pr_jobs"], sorted(self.jobs))
        self.assertEqual(report["review_candidate_pr_jobs"], [])
        self.assertEqual(report["review_candidate_target_ids"], {})

    def test_inventory_selection_includes_target_overrides_and_supplements(self):
        from unittest.mock import Mock
        inventory = Mock()
        packages, targets, owner = {"p": {}}, {"p/lib:p": {}}, {"p/lib:p": "pr-workspace"}
        inventory.inventory.return_value = packages, targets
        inventory.assignments.return_value = owner
        inventory.selected_targets.return_value = [{"package": "p", "kind": "test", "name": "extra"}]
        inventory.target_id.return_value = "p/test:extra"
        policy = {"schema_version": 1, "jobs": {"pr-workspace": {"tier": "pull_request"},
                                                 "nightly": {"tier": "nightly"}}}
        self.assertEqual(impact.job_targets_from_inventory(self.metadata, policy, inventory),
                         {"pr-workspace": ["p/test:extra"]})
        inventory.inventory.assert_called_once_with(self.metadata)
        inventory.assignments.assert_called_once_with(targets, packages, policy)
        inventory.selected_targets.assert_called_once_with("pr-workspace", targets, owner, policy)
        inventory.target_id.assert_called_once_with("p", "test", "extra")

    def test_metadata_failure_reports_no_candidates(self):
        scripts = self.root / "scripts"
        scripts.mkdir()
        (scripts / "ci-test-matrix.json").write_text(json.dumps({"jobs": {
            job: {"tier": "pull_request"} for job in self.jobs}}))
        out = self.root / "report.json"
        with patch.object(impact, "ROOT", self.root), patch.object(
                impact, "candidate_changes", return_value=[("M", "crates/core/src/lib.rs")]), patch.object(
                impact.subprocess, "run", side_effect=subprocess.TimeoutExpired("cargo", 30)):
            impact.run_report("base", "candidate", out, "pull_request")
        report = json.loads(out.read_text())
        self.assertEqual(report["status"], "full_fallback")
        self.assertEqual(report["reason"], "metadata_diff_or_inventory_unavailable")
        self.assertEqual(report["all_accounted_pr_jobs"], sorted(self.jobs))
        self.assertEqual(report["review_candidate_pr_jobs"], [])
        self.assertEqual(report["hypothetical_retained_pr_jobs"], sorted(self.jobs))
        self.assertEqual(report["changes"], [{"status": "M", "path": "crates/core/src/lib.rs"}])

    def test_expected_context_and_storage_safety_hold(self):
        policy = {"jobs": {"pr-ops": {"features": ["default"], "services": ["docker"],
                                       "package_features": {"ops": ["special"]}},
                            "pr-storage-sql": {"features": [], "services": ["docker"]}}}
        self.assertEqual(impact.expected_pr_targets({
            "pr-ops": ["ops/test:ops", "other/lib:other"],
            "pr-storage-sql": ["core/lib:core"],
        }, policy), {
            "pr-ops": {"ops/test:ops": {"features": ["special"], "services": ["docker"]},
                       "other/lib:other": {"features": ["default"], "services": ["docker"]}},
            "pr-storage-sql": {"core/lib:core": {"features": [], "services": ["docker"]}},
        })
        result = self.analyze([("M", "crates/gateway/src/lib.rs")])
        self.assertIn("pr-storage-sql", result["graph_unaffected_pr_jobs"])
        self.assertNotIn("pr-storage-sql", result["review_candidate_pr_jobs"])
        self.assertIn("pr-storage-sql", result["hypothetical_retained_pr_jobs"])

    def test_malformed_git_records(self):
        for raw in (b"", b"M\0x", b"M\0", b"M\0x\0A\0x\0"):
            with self.subTest(raw=raw), self.assertRaises(impact.FullFallback):
                impact.parse_changes(raw)


if __name__ == "__main__":
    unittest.main()
