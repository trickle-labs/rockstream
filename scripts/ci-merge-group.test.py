#!/usr/bin/env python3
"""Exercise merge-group selection and admission using real temporary Git histories."""
import copy
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parent
COORD = "crates/rockstream-control/src/lib.rs"
MODEL = "formal/m2_frontier_agg.fizz"
REPO = "trickle-labs/rockstream"
CHECK_JOBS = ("check-quality", "current-stable-compile", "check-tests", "gateway",
              "postgres-differential", "control-plane-ha", "formal-verify", "verus-verify",
              "verus-consumer", "nexmark-regression-gate", "benchmark", "docker-build",
              "security-release-process")


class MergeGroupTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.tmp = Path(tmp.name)
        self.root = self.tmp / "repo"
        self.root.mkdir()
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GITHUB_")}
        self.git("init", "-q", "-b", "main")
        self.write(COORD, "pub fn value() -> u32 { 1 }\n")
        self.write(MODEL, "model baseline\n")
        self.write("ROADMAP.md", "baseline\n")
        self.base = self.commit("base")
        self.output = self.tmp / "outputs"
        self.event = self.tmp / "event.json"

    def git(self, *args):
        return subprocess.run(["git", "-c", "user.name=CI test", "-c", "user.email=ci@example.invalid",
                               "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
                              cwd=self.root, env=self.env, check=True, capture_output=True, text=True).stdout.strip()

    def write(self, path, content):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(content)

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-qm", message)
        return self.git("rev-parse", "HEAD")

    def event_for(self, head, base=None):
        base = self.base if base is None else base
        ref = f"refs/heads/gh-readonly-queue/main/pr-17-{base}"
        payload = {"action": "checks_requested", "repository": {"full_name": REPO},
                   "merge_group": {"base_sha": base, "head_sha": head,
                                   "base_ref": "refs/heads/main", "head_ref": ref}}
        env = {**self.env, "GITHUB_EVENT_NAME": "merge_group", "GITHUB_REPOSITORY": REPO,
               "GITHUB_EVENT_PATH": str(self.event), "GITHUB_SHA": head, "GITHUB_REF": ref,
               "GITHUB_OUTPUT": str(self.output)}
        self.event.write_text(json.dumps(payload))
        return payload, env

    def run_script(self, script, env, *args, cwd=None):
        command = ["bash"] if script.endswith(".sh") else [sys.executable, "-B"]
        return subprocess.run([*command, str(SCRIPTS / script), *args], cwd=cwd or self.root,
                              env=env, capture_output=True, text=True)

    def select(self, env, paths):
        result = self.run_script("ci-selection.py", env)
        self.assertEqual((result.returncode, result.stderr), (0, ""), result.stderr)
        data = json.loads((self.root / "target/ci-selection.json").read_text())
        group = json.loads(self.event.read_text())["merge_group"]
        expected = {**group, "tree_sha": self.git("rev-parse", "HEAD^{tree}")}
        self.assertEqual(data, {"revision": group["head_sha"], "scope": "full", "expensive": True,
                                "reason": "full qualification required", "paths": sorted(paths),
                                "deferred": False, "merge_group": expected})
        self.assertEqual(json.loads(result.stdout), data)
        outputs = {"expensive": "true", "scope": "full", "deferred": "false",
                   "merge_group_base": group["base_sha"], "merge_group_head": group["head_sha"],
                   "merge_group_tree": expected["tree_sha"]}
        self.assertEqual(self.output.read_text(), "".join(f"{k}={v}\n" for k, v in outputs.items()))
        return outputs

    def needs(self, outputs, command="check"):
        jobs = {"check": CHECK_JOBS, "check-verus": ("verus-qualify",),
                "check-benchmarks": ("benchmark-suites",)}[command]
        return {"ci-policy": {"result": "success", "outputs": outputs},
                **{job: {"result": "success"} for job in jobs}}

    def gate(self, env, needs, command="check", cwd=None):
        return self.run_script("ci-scope.py", {**env, "CI_NEEDS": json.dumps(needs)}, command, cwd=cwd)

    def test_multi_commit_group_and_immutable_base(self):
        self.write(COORD, "pub fn value() -> u32 { 2 }\n")
        earlier = self.commit("earlier coordination change")
        self.write("ROADMAP.md", "later prose\n")
        head = self.commit("later PR")
        _, env = self.event_for(head)
        self.git("update-ref", "refs/remotes/origin/main", earlier)
        self.select({**env, "GITHUB_BASE_REF": "main", "BASE": "HEAD~1"}, [COORD, "ROADMAP.md"])

    def test_prose_group_is_full_even_if_previous_pr_was_lightweight(self):
        self.write("ROADMAP.md", "new prose\n")
        _, env = self.event_for(self.commit("prose"))
        self.select(env, ["ROADMAP.md"])

    def test_rename_and_deletion_include_old_paths(self):
        self.git("mv", COORD, "moved.rs")
        (self.root / MODEL).unlink()
        _, env = self.event_for(self.commit("rename and delete"))
        self.select(env, [COORD, MODEL, "moved.rs"])

    def test_invalid_event_or_checkout_cannot_publish_selection(self):
        self.write("ROADMAP.md", "new prose\n")
        head = self.commit("candidate")
        payload, env = self.event_for(head)
        mutations = [("action", "destroyed"), ("repository", {"full_name": "other/repo"})]
        for key, value in mutations:
            with self.subTest(key=key):
                self.event.write_text(json.dumps({**payload, key: value}))
                self.assertNotEqual(self.run_script("ci-selection.py", env).returncode, 0)
                self.assertFalse(self.output.exists())
        for key, value in (("base_sha", "--bad"), ("base_sha", "9" * 40), ("head_sha", self.base),
                           ("base_ref", "refs/heads/other"), ("head_ref", "refs/heads/main")):
            with self.subTest(key=key, value=value):
                invalid = copy.deepcopy(payload)
                invalid["merge_group"][key] = value
                self.event.write_text(json.dumps(invalid))
                self.assertNotEqual(self.run_script("ci-selection.py", env).returncode, 0)
                self.assertFalse(self.output.exists())
        self.event.write_text(json.dumps(payload))
        self.git("checkout", "--detach", self.base)
        self.assertNotEqual(self.run_script("ci-selection.py", env).returncode, 0)
        self.assertFalse(self.output.exists())
        self.assertFalse((self.root / "target/ci-selection.json").exists())

    def test_nonancestor_group_base_rejected(self):
        self.write("ROADMAP.md", "candidate\n")
        head = self.commit("candidate")
        self.git("checkout", "--detach", self.base)
        self.write("ROADMAP.md", "unrelated branch\n")
        other = self.commit("unrelated")
        self.git("checkout", "--detach", head)
        _, env = self.event_for(head, other)
        self.assertNotEqual(self.run_script("ci-selection.py", env).returncode, 0)
        self.assertFalse(self.output.exists())

    def test_every_aggregator_rejects_stale_or_missing_identity(self):
        self.write("ROADMAP.md", "candidate\n")
        _, env = self.event_for(self.commit("candidate"))
        outputs = self.select(env, ["ROADMAP.md"])
        for command, label in (("check", "Check"), ("check-verus", "Verus phases"),
                               ("check-benchmarks", "Benchmark suites")):
            with self.subTest(command=command):
                good = self.gate(env, self.needs(outputs, command), command)
                self.assertEqual((good.returncode, good.stdout, good.stderr),
                                 (0, f"{label} passed (full CI); excluded jobs are not execution evidence.\n", ""))
                for field in ("merge_group_base", "merge_group_head", "merge_group_tree"):
                    for wrong in (None, "9" * 40):
                        bad = dict(outputs)
                        if wrong is None:
                            del bad[field]
                        else:
                            bad[field] = wrong
                        result = self.gate(env, self.needs(bad, command), command)
                        self.assertEqual((result.returncode, result.stdout, result.stderr),
                                         (1, "", "::error::merge-group qualification identity mismatch\n"))

    def test_group_rejects_deferred_prose_failed_and_cancelled_jobs(self):
        self.write("ROADMAP.md", "candidate\n")
        _, env = self.event_for(self.commit("candidate"))
        outputs = self.select(env, ["ROADMAP.md"])
        for command in ("check", "check-verus", "check-benchmarks"):
            for bad in ({**outputs, "deferred": "true"}, {**outputs, "scope": "prose", "expensive": "false"}):
                needs = self.needs(bad, command)
                if command != "check" and bad["scope"] == "prose":
                    needs[next(k for k in needs if k != "ci-policy")]["result"] = "skipped"
                result = self.gate(env, needs, command)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, "")
            for outcome in ("failure", "cancelled", "skipped", None):
                needs = self.needs(outputs, command)
                key = next(k for k in needs if k != "ci-policy")
                if outcome is None:
                    del needs[key]
                else:
                    needs[key]["result"] = outcome
                result = self.gate(env, needs, command)
                self.assertEqual((result.returncode, result.stdout), (1, ""))

    def test_shallow_aggregate_checkout_does_not_need_base_history(self):
        self.write("ROADMAP.md", "candidate\n")
        _, env = self.event_for(self.commit("candidate"))
        outputs = self.select(env, ["ROADMAP.md"])
        shallow = self.tmp / "shallow"
        subprocess.run(["git", "clone", "-q", "--depth=1", self.root.as_uri(), str(shallow)],
                       check=True, capture_output=True)
        self.assertEqual(self.gate(env, self.needs(outputs), cwd=shallow).returncode, 0)
        self.assertNotEqual(self.run_script("ci-selection.py", env, cwd=shallow).returncode, 0)

    def test_coupling_checks_earlier_change_and_model_touch(self):
        self.write(COORD, "pub fn value() -> u32 { 2 }\n")
        self.commit("earlier coordination change")
        self.write("ROADMAP.md", "later prose\n")
        _, env = self.event_for(self.commit("later PR"))
        result = self.run_script("check-path-coupling.sh", {**env, "BASE": "HEAD~1"})
        expected = ("\nPATH-COUPLING VIOLATION: coordination source or DESIGN.md changed without a\n"
                    "corresponding touch to formal/*.fizz or FIZZBEE_TEST_PLAN.md.\n\n"
                    f"Changed coordination files:\n{COORD}\n\n"
                    "Fix: update the relevant FizzBee model and/or FIZZBEE_TEST_PLAN.md §3.6\n"
                    "to reflect the protocol change before merging.\n\n"
                    "See FIZZBEE_TEST_PLAN.md §4.4 DC.2 for the full policy.\n")
        self.assertEqual((result.returncode, result.stdout, result.stderr), (1, expected, ""))
        self.write(MODEL, "model updated\n")
        _, env = self.event_for(self.commit("model update"))
        result = self.run_script("check-path-coupling.sh", env)
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (0, "check-path-coupling: coordination change accompanied by model touch — OK.\n", ""))

    def test_coupling_rejects_rename_out_of_coordination_and_unusual_path(self):
        self.git("mv", COORD, "renamed.rs")
        _, env = self.event_for(self.commit("rename out"))
        result = self.run_script("check-path-coupling.sh", env)
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"Changed coordination files:\n{COORD}\n", result.stdout)
        self.write("new\npath.md", "unusual path\n")
        _, env = self.event_for(self.commit("newline path"))
        result = self.run_script("check-path-coupling.sh", env)
        self.assertEqual((result.returncode, result.stdout, result.stderr),
                         (1, "", "merge-group: unsupported merge-group path for coupling check\n"))


if __name__ == "__main__":
    unittest.main()
