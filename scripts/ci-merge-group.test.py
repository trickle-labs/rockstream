#!/usr/bin/env python3
"""Exercise merge-group admission against real multi-commit Git histories."""

import contextlib
import copy
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("merge_group", SCRIPTS / "ci-merge-group.py")
group = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(group)


class MergeGroupTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        self.event = self.root / "event.json"
        self.output = self.root / "outputs"
        self.git("init", "-q")
        self.write("crates/rockstream-control/src/lib.rs", "fn epoch() -> u32 { 1 }\n")
        self.write("ROADMAP.md", "old\n")
        self.base = self.commit("base")
        self.write("crates/rockstream-control/src/lib.rs", "fn epoch() -> u32 { 2 }\n")
        self.commit("first queued change")
        self.write("ROADMAP.md", "new\n")
        self.head = self.commit("second queued change")
        self.ref = group.QUEUE_PREFIX + "pr-2-fixture"
        self.payload = {"action": "checks_requested", "repository": {"full_name": group.REPO},
                        "merge_group": {"base_sha": self.base, "head_sha": self.head,
                                        "base_ref": "refs/heads/main", "head_ref": self.ref}}
        self.env = {**{k: v for k, v in os.environ.items() if not k.startswith("GITHUB_")},
                    "GITHUB_EVENT_NAME": "merge_group", "GITHUB_REPOSITORY": group.REPO,
                    "GITHUB_EVENT_PATH": str(self.event), "GITHUB_REF": self.ref, "GITHUB_SHA": self.head,
                    "GITHUB_OUTPUT": str(self.output)}
        self.save_event()

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=CI test", "-c", "user.email=ci@example.invalid",
                               "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null",
                               *args], cwd=self.repo, check=True,
                              capture_output=True, text=True).stdout.strip()

    def write(self, path, value):
        p = self.repo / path
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(value)

    def commit(self, message):
        self.git("add", ".")
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def save_event(self):
        self.event.write_text(json.dumps(self.payload))

    def snapshot(self, *, include_paths=True):
        with contextlib.chdir(self.repo):
            return group.snapshot(self.env, include_paths=include_paths)

    def run_script(self, script, *args, env=None):
        executable = "bash" if script.endswith(".sh") else sys.executable
        return subprocess.run([executable, str(SCRIPTS / script), *args], cwd=self.repo,
                              env=self.env if env is None else env, capture_output=True, text=True)

    def advance_event(self):
        self.head = self.git("rev-parse", "HEAD")
        self.payload["merge_group"]["head_sha"] = self.head
        self.env["GITHUB_SHA"] = self.head
        self.save_event()

    def needs(self):
        return {"ci-policy": {"result": "success", "outputs": {
            "scope": "full", "expensive": "true", "deferred": "false",
            "merge_group_identity": self.snapshot()["token"]}}}

    def test_complete_group_diff_includes_earlier_changes(self):
        result = self.snapshot()
        self.assertEqual(result, {
            "identity": {"base_sha": self.base, "head_sha": self.head,
                         "tree_sha": self.git("rev-parse", "HEAD^{tree}"),
                         "base_ref": "refs/heads/main", "head_ref": self.ref},
            "token": f"{self.base}:{self.head}:{self.git('rev-parse', 'HEAD^{tree}')}",
            "paths": ["ROADMAP.md", "crates/rockstream-control/src/lib.rs"],
        })
        last = self.git("diff", "--name-only", "HEAD~1", "HEAD")
        self.assertEqual(last, "ROADMAP.md")
        proc = self.run_script("ci-merge-group.py", "coupling")
        self.assertEqual((proc.returncode, proc.stdout, proc.stderr),
                         (0, f"{self.base}..{self.head}\nROADMAP.md\ncrates/rockstream-control/src/lib.rs\n", ""))
        self.assertEqual(self.snapshot(include_paths=False), {k: v for k, v in result.items() if k != "paths"})

    def test_rename_and_deletion_preserve_both_paths(self):
        self.git("mv", "crates/rockstream-control/src/lib.rs", "renamed.rs")
        self.git("rm", "ROADMAP.md")
        self.commit("rename and delete")
        self.advance_event()
        self.assertEqual(self.snapshot()["paths"],
                         ["ROADMAP.md", "crates/rockstream-control/src/lib.rs", "renamed.rs"])

    def test_ambiguous_filename_rejected(self):
        self.write("crates/rockstream-control/src/line\nbreak.rs", "// fixture\n")
        self.commit("ambiguous path")
        self.advance_event()
        with self.assertRaisesRegex(ValueError, "^unsupported merge-group diff path$"):
            self.snapshot()
        proc = self.run_script("ci-merge-group.py", "coupling")
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(proc.stdout, "")

    def test_wrong_or_missing_event_identity_rejected(self):
        original = copy.deepcopy(self.payload)
        for key, value, reason in (("base_sha", "--bad", "invalid merge-group commit identities"),
                                   ("head_sha", self.base, "invalid merge-group commit identities"),
                                   ("base_ref", "refs/heads/other", "unexpected merge-group refs"),
                                   ("head_ref", group.QUEUE_PREFIX + "other", "unexpected merge-group refs")):
            with self.subTest(key=key):
                self.payload = copy.deepcopy(original)
                self.payload["merge_group"][key] = value
                self.save_event()
                with self.assertRaisesRegex(ValueError, f"^{reason}$"):
                    self.snapshot()
        self.payload = copy.deepcopy(original)
        self.payload["action"] = "destroyed"
        self.save_event()
        with self.assertRaisesRegex(ValueError, "^unexpected merge-group action$"):
            self.snapshot()
        self.payload = copy.deepcopy(original)
        self.payload["repository"]["full_name"] = "fork/rockstream"
        self.save_event()
        with self.assertRaisesRegex(ValueError, "^unexpected merge-group repository$"):
            self.snapshot()
        self.payload = copy.deepcopy(original)
        del self.payload["merge_group"]["base_sha"]
        self.save_event()
        self.assertEqual(self.run_script("ci-merge-group.py", "snapshot").returncode, 1)

    def test_unrelated_and_missing_base_rejected(self):
        unrelated = self.git("commit-tree", self.git("rev-parse", "HEAD^{tree}"), "-m", "unrelated")
        for base in (unrelated, "0" * 40):
            with self.subTest(base=base):
                self.payload["merge_group"]["base_sha"] = base
                self.save_event()
                with self.assertRaises(subprocess.CalledProcessError):
                    self.snapshot()

    def test_stale_checkout_rejected(self):
        self.write("ROADMAP.md", "later\n")
        self.commit("replacement candidate")
        with self.assertRaisesRegex(ValueError, "^merge-group checkout revision mismatch$"):
            self.snapshot()
        self.assertEqual(self.run_script("ci-merge-group.py", "snapshot").returncode, 1)

    def test_admission_rejects_stale_or_nonfull_selection(self):
        needs = self.needs()
        with contextlib.chdir(self.repo):
            group.check_admission(self.env, needs)
            for key, value in (("scope", "prose"), ("deferred", "true"), ("expensive", "false"),
                               ("merge_group_identity", "stale"), ("merge_group_identity", None)):
                bad = copy.deepcopy(needs)
                bad["ci-policy"]["outputs"][key] = value
                with self.subTest(key=key), self.assertRaises(ValueError):
                    group.check_admission(self.env, bad)
            bad = copy.deepcopy(needs)
            bad["ci-policy"]["result"] = "cancelled"
            with self.assertRaises(ValueError):
                group.check_admission(self.env, bad)
        self.write("ROADMAP.md", "replacement\n")
        self.commit("new head")
        self.advance_event()
        with contextlib.chdir(self.repo), self.assertRaisesRegex(ValueError, "^merge-group selection identity mismatch$"):
            group.check_admission(self.env, needs)

    def test_prose_only_group_still_selects_full_and_checks_identity(self):
        # Point the base at the preceding commit, leaving only a prose change.
        self.payload["merge_group"]["base_sha"] = self.git("rev-parse", "HEAD~1")
        self.save_event()
        result = self.snapshot()
        proc = self.run_script("ci-selection.py")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        selection = json.loads((self.repo / "target/ci-selection.json").read_text())
        self.assertEqual(selection, {"revision": self.head, "scope": "full", "expensive": True,
                                     "reason": "full qualification required", "paths": ["ROADMAP.md"],
                                     "deferred": False, "merge_group": result["identity"]})
        self.assertEqual(self.output.read_text(),
                         f"expensive=true\nscope=full\ndeferred=false\nmerge_group_identity={result['token']}\n")
        needs = self.needs()
        for command, jobs in (("check-verus", ["verus-qualify"]), ("check-benchmarks", ["benchmark-suites"]),
                              ("check", ["check-quality", "verus-verify", "nexmark-regression-gate", "benchmark",
                                         "check-tests", "gateway", "postgres-differential", "control-plane-ha",
                                         "formal-verify", "docker-build", "verus-consumer", "current-stable-compile",
                                         "security-release-process"])):
            good = {**needs, **{name: {"result": "success"} for name in jobs}}
            proc = self.run_script("ci-scope.py", command, env={**self.env, "CI_NEEDS": json.dumps(good)})
            self.assertEqual(proc.returncode, 0, proc.stderr)
            for mutation in ("stale", "missing", "skipped", "failure", "cancelled"):
                bad = copy.deepcopy(good)
                if mutation == "stale":
                    bad["ci-policy"]["outputs"]["merge_group_identity"] = "wrong"
                elif mutation == "missing":
                    del bad["ci-policy"]["outputs"]["merge_group_identity"]
                else:
                    bad[jobs[0]]["result"] = mutation
                proc = self.run_script("ci-scope.py", command, env={**self.env, "CI_NEEDS": json.dumps(bad)})
                with self.subTest(command=command, mutation=mutation):
                    self.assertEqual(proc.returncode, 1)
                    self.assertEqual(proc.stdout, "")

    def test_shallow_aggregate_validates_without_base_object(self):
        needs = self.needs()
        shallow = self.root / "shallow"
        subprocess.run(["git", "clone", "--quiet", "--depth=1", self.repo.as_uri(), str(shallow)],
                       check=True, capture_output=True, text=True)
        with contextlib.chdir(shallow):
            self.assertEqual(group.git("rev-parse", "--is-shallow-repository").decode().strip(), "true")
            with self.assertRaises(subprocess.CalledProcessError):
                group.git("cat-file", "-e", self.base + "^{commit}")
            group.check_admission(self.env, needs)
            with self.assertRaises(subprocess.CalledProcessError):
                group.snapshot(self.env)
        check = {**needs, "verus-qualify": {"result": "success"}}
        proc = subprocess.run([sys.executable, "-B", str(SCRIPTS / "ci-scope.py"), "check-verus"],
                              cwd=shallow, env={**self.env, "CI_NEEDS": json.dumps(check)},
                              capture_output=True, text=True)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        del check["verus-qualify"]
        proc = subprocess.run([sys.executable, "-B", str(SCRIPTS / "ci-scope.py"), "check-verus"],
                              cwd=shallow, env={**self.env, "CI_NEEDS": json.dumps(check)},
                              capture_output=True, text=True)
        self.assertEqual(proc.returncode, 1)
        self.assertEqual(proc.stdout, "")
        self.assertIn("CI dependency set differs from the required jobs", proc.stderr)

    def test_empty_net_diff_still_requires_full_qualification(self):
        self.git("checkout", self.base, "--", ".")
        self.commit("restore base tree")
        self.advance_event()
        self.assertEqual(self.snapshot()["paths"], [])
        self.assertEqual(self.git("rev-parse", "HEAD^{tree}"), self.git("rev-parse", self.base + "^{tree}"))
        proc = self.run_script("ci-selection.py")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        selection = json.loads((self.repo / "target/ci-selection.json").read_text())
        self.assertEqual((selection["scope"], selection["expensive"], selection["deferred"], selection["paths"]),
                         ("full", True, False, []))

    def test_path_coupling_uses_entire_candidate_and_fails_closed(self):
        proc = self.run_script("check-path-coupling.sh")
        self.assertEqual(proc.returncode, 1, proc.stdout + proc.stderr)
        self.assertIn("PATH-COUPLING VIOLATION", proc.stdout)
        self.assertIn("crates/rockstream-control/src/lib.rs", proc.stdout)
        self.write("formal/m2_frontier_agg.fizz", "// model update\n")
        self.commit("model update")
        self.advance_event()
        proc = self.run_script("check-path-coupling.sh")
        self.assertEqual((proc.returncode, proc.stdout),
                         (0, "check-path-coupling: coordination change accompanied by model touch — OK.\n"))
        self.payload["merge_group"]["base_sha"] = "0" * 40
        self.save_event()
        proc = self.run_script("check-path-coupling.sh")
        self.assertNotEqual(proc.returncode, 0)
        self.assertNotIn("OK", proc.stdout)


if __name__ == "__main__":
    unittest.main()
