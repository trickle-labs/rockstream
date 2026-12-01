#!/usr/bin/env python3
"""Negative controls for qualification selection and candidate image reuse."""
import importlib.util
import contextlib
import io
import json
import os
import re
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("selection", ROOT / "scripts/ci-selection.py")
selection = importlib.util.module_from_spec(spec)
spec.loader.exec_module(selection)


class PolicyTests(unittest.TestCase):
    def test_revision_bound_selection_artifact_and_output(self):
        for event_name, draft in (("pull_request", False), ("pull_request", True),
                                  ("workflow_dispatch", True), ("push", False), ("schedule", False)):
            with self.subTest(event_name=event_name, draft=draft), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                event = root / "event.json"
                event.write_text(json.dumps({"pull_request": {"base": {"sha": "base"}, "draft": draft}}))
                changed = "docs/implementation-plans/plan.md\0sign-offs/progress.md\0"
                with patch.dict(os.environ, {"GITHUB_EVENT_NAME": event_name, "GITHUB_EVENT_PATH": str(event),
                                             "GITHUB_SHA": "candidate", "GITHUB_OUTPUT": str(root / "output")}), \
                     patch.object(selection.subprocess, "run", return_value=subprocess.CompletedProcess(
                         [], 0, changed, "")) as run, \
                     contextlib.chdir(root), contextlib.redirect_stdout(io.StringIO()):
                    selection.main()
                prose = event_name == "pull_request"
                deferred = prose and draft
                lane = "prose" if prose else "full"
                self.assertEqual(json.loads((root / "target/ci-selection.json").read_text()), {
                    "revision": "candidate", "expensive": not prose, "scope": lane,
                    "deferred": deferred,
                    "reason": "prose-only PR" if prose else "full qualification required",
                    "paths": ["docs/implementation-plans/plan.md", "sign-offs/progress.md"] if prose else [],
                })
                self.assertEqual((root / "output").read_text(),
                                 f"expensive={str(not prose).lower()}\nscope={lane}\n"
                                 f"deferred={str(deferred).lower()}\n")
                if prose:
                    self.assertEqual(run.call_args.args,
                                     (["git", "diff", "--name-only", "--no-renames", "-z", "base", "candidate"],))
                else:
                    run.assert_not_called()

    def test_required_checks_fail_closed_and_expensive_steps_are_guarded(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        blocks = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        check = blocks["check"]
        dependencies = re.findall(r"^      - ([\w-]+)$", check, re.M)
        self.assertEqual(dependencies, [
            "ci-policy", "check-quality", "current-stable-compile", "check-tests", "gateway",
            "postgres-differential", "control-plane-ha", "formal-verify",
            "verus-verify", "verus-consumer", "nexmark-regression-gate", "benchmark", "docker-build",
            "security-release-process",
        ])
        self.assertIn("run: python3 scripts/ci-scope.py check", check)
        self.assertIn("CI_NEEDS: ${{ toJSON(needs) }}", check)
        for job in ("nexmark-regression-gate",):
            block = blocks[job]
            self.assertIn("    needs: ci-policy\n", block)
            steps = re.split(r"^      - ", block.split("    steps:\n")[1], flags=re.M)[1:]
            self.assertIn('run: test "$EXPENSIVE" = true || test "$EXPENSIVE" = false', steps[0])
            for step in steps[1:-1]:
                self.assertRegex(step, r"if: (always\(\) && )?needs.ci-policy.outputs.expensive == 'true'")
            self.assertIn("if: needs.ci-policy.outputs.expensive == 'false'", steps[-1])
        for job in ("check-tests", "gateway", "postgres-differential", "formal-verify", "docker-build", "benchmark-suites", "verus-consumer", "verus-qualify"):
            self.assertIn("needs: ci-policy", blocks[job])
            self.assertIn("if: needs.ci-policy.outputs.deferred == 'false' && "
                          "needs.ci-policy.outputs.scope == 'full'", blocks[job])
        self.assertIn("needs: docker-build", blocks["control-plane-ha"])

    def test_merge_group_workflow_wiring(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        blocks = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        self.assertEqual(blocks["merge_group"].strip(), "types: [checks_requested]\n    branches: [main]")
        self.assertIn("merge_group_identity: ${{ steps.select.outputs.merge_group_identity }}", blocks["ci-policy"])
        self.assertIn("fetch-depth: 0", blocks["ci-policy"])
        self.assertIn("fetch-depth: 0", blocks["check-quality"])
        self.assertIn("run: python3 -B scripts/ci-merge-group.test.py", blocks["check-quality"])
        self.assertIn("permissions:\n  contents: read\n", workflow)
        self.assertNotIn("actions: write", workflow)
        self.assertIn("group: ci-${{ github.event_name }}-${{ github.event.pull_request.number || github.ref }}", workflow)
        self.assertIn(
            "cancel-in-progress: ${{ github.event_name != 'push' || github.ref != 'refs/heads/main' }}",
            workflow,
        )
        for job in ("check", "verus-verify", "benchmark"):
            self.assertIn("run: python3 scripts/ci-scope.py check", blocks[job])
        self.assertIn("if: startsWith(github.ref, 'refs/tags/v')", blocks["release-version-check"])

    def test_draft_admission_wiring(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        blocks = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        self.assertIn("types: [opened, reopened, synchronize, ready_for_review, converted_to_draft]",
                      blocks["pull_request"])
        self.assertIn("deferred: ${{ steps.select.outputs.deferred }}", blocks["ci-policy"])
        self.assertIn("    if: always()\n", blocks["check"])
        self.assertIn("run: python3 scripts/ci-scope.py check", blocks["check"])
        full = "needs.ci-policy.outputs.deferred == 'false' && needs.ci-policy.outputs.scope == 'full'"
        all_ready = "needs.ci-policy.outputs.deferred == 'false'"
        aggregate = "always() && needs.ci-policy.outputs.deferred != 'true'"
        expected = {
            **dict.fromkeys(("current-stable-compile", "verus-qualify", "verus-consumer",
                            "security-release-process", "check-tests", "gateway", "postgres-differential",
                            "formal-verify", "benchmark-suites", "docker-build"), full),
            **dict.fromkeys(("check-quality", "nexmark-regression-gate"), all_ready),
            **dict.fromkeys(("verus-verify",), aggregate),
            "benchmark": f"{aggregate} && needs.benchmark-suites.result != 'cancelled'",
        }
        for job, condition in expected.items():
            with self.subTest(job=job):
                self.assertIn(f"    if: {condition}\n", blocks[job])
        self.assertIn("needs: docker-build", blocks["control-plane-ha"])
        self.assertIn("if: startsWith(github.ref, 'refs/tags/v')", blocks["release-version-check"])

    def test_invalid_draft_state_fails_before_diff(self):
        for state in (None, "false", 0):
            with self.subTest(state=state), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                event = root / "event.json"
                event.write_text(json.dumps({"pull_request": {"base": {"sha": "base"}, "draft": state}}))
                with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "pull_request",
                                             "GITHUB_EVENT_PATH": str(event), "GITHUB_SHA": "candidate",
                                             "GITHUB_OUTPUT": str(root / "output")}), \
                     patch.object(selection.subprocess, "run") as run, contextlib.chdir(root):
                    with self.assertRaisesRegex(ValueError, "missing or invalid pull request draft state"):
                        selection.main()
                run.assert_not_called()
                self.assertFalse((root / "output").exists())

    def test_preflight_is_part_of_required_selection_before_expensive_fanout(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        blocks = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        policy = blocks["ci-policy"]
        self.assertIn("if: steps.select.outputs.scope == 'full'", policy)
        self.assertIn('components: rustfmt', policy)
        self.assertIn('CI_SCOPE: ${{ steps.select.outputs.scope }}', policy)
        self.assertIn('run: bash scripts/ci-preflight.sh "$CI_SCOPE"', policy)
        self.assertLess(policy.index("run: python3 scripts/ci-selection.py"),
                        policy.index("run: bash scripts/ci-preflight.sh"))
        self.assertNotIn("continue-on-error", policy)
        self.assertNotIn("cargo fmt --all --check", blocks["check-quality"])
        self.assertNotIn("bash scripts/check-documentation.sh", blocks["check-quality"])
        self.assertNotIn("bash scripts/check-documentation.test.sh", blocks["check-quality"])
        self.assertIn("bash scripts/ci-preflight.sh full", (ROOT / "Makefile").read_text())
        for job in ("check-quality", "current-stable-compile", "check-tests", "gateway",
                    "postgres-differential", "formal-verify", "docker-build",
                    "benchmark-suites", "verus-consumer", "verus-qualify",
                    "security-release-process", "nexmark-regression-gate"):
            with self.subTest(job=job):
                self.assertIn("needs: ci-policy", blocks[job])
                self.assertNotIn("if: always()", blocks[job].split("    steps:", 1)[0])
        self.assertIn("needs: docker-build", blocks["control-plane-ha"])

    def test_balanced_shards_benchmarks_and_clean_consumer_keep_their_gates(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        blocks = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        self.assertIn(
            "cancel-in-progress: ${{ github.event_name != 'push' || github.ref != 'refs/heads/main' }}",
            workflow,
        )
        self.assertEqual(re.findall(r"^          - ([\w-]+)$", blocks["check-tests"], re.M), [
            "workspace", "crates", "sim-unit", "sim-integration", "oracle", "ops",
            "storage-sql", "gateway-components",
        ])
        self.assertIn('CARGO_INCREMENTAL: "0"', blocks["check-tests"])
        self.assertIn('CARGO_PROFILE_TEST_DEBUG: "0"', blocks["check-tests"])
        self.assertIn("run: python3 scripts/ci-test-inventory.py run --job pr-${{ matrix.shard }}", blocks["check-tests"])
        self.assertIn("if: matrix.shard == 'oracle'", blocks["check-tests"])
        self.assertIn("docker pull apache/kafka-native:3.8.0", blocks["check-tests"])
        self.assertIn("for attempt in 1 2 3 4 5; do", blocks["check-tests"])
        self.assertIn('if [ "$attempt" -eq 5 ]; then', blocks["check-tests"])
        self.assertIn("suite: [ops, storage, runtime, control]", blocks["benchmark-suites"])
        self.assertIn("fail-fast: false", blocks["benchmark-suites"])
        self.assertIn('run: bash scripts/run-benchmark-gate.sh "${{ matrix.suite }}"', blocks["benchmark-suites"])
        self.assertIn("name: Performance-regression gate (ops/storage/runtime/control)", blocks["benchmark"])
        self.assertIn("needs: [ci-policy, benchmark-suites]", blocks["benchmark"])
        self.assertIn(
            "if: always() && needs.ci-policy.outputs.deferred != 'true' "
            "&& needs.benchmark-suites.result != 'cancelled'",
            blocks["benchmark"],
        )
        self.assertIn("run: python3 scripts/ci-scope.py check-benchmarks", blocks["benchmark"])
        self.assertIn("CI_NEEDS: ${{ toJSON(needs) }}", blocks["benchmark"])
        self.assertIn("run: make qualify-verus", blocks["verus-qualify"])
        self.assertIn("phase: [debug, release]", blocks["verus-qualify"])
        self.assertIn("os: [ubuntu-latest, macos-15]", blocks["verus-qualify"])
        evidence = (ROOT / ".github/workflows/v072-evidence-checks.yml").read_text()
        self.assertIn("runs-on: macos-15", evidence)
        self.assertNotIn("runs-on: macos-14", evidence)
        self.assertIn("VERUS_QUALIFICATION_PHASE: ${{ matrix.phase }}", blocks["verus-qualify"])
        self.assertIn("VERUS_MUTATION_OUTPUT: evidence/verus/${{ matrix.target }}/${{ matrix.phase }}/mutations", blocks["verus-qualify"])
        self.assertIn("needs: [ci-policy, verus-qualify]\n    if: always()", blocks["verus-verify"])
        self.assertIn("name: Verus verify and qualify (VS6) (${{ matrix.check_os }}, ${{ matrix.target }})", blocks["verus-verify"])
        self.assertIn("          - os: macos-15\n            check_os: macos-14\n            target: aarch64-apple-darwin", blocks["verus-verify"])
        self.assertIn("runs-on: ${{ matrix.os }}", blocks["verus-verify"])
        self.assertIn("run: python3 scripts/ci-scope.py check-verus", blocks["verus-verify"])
        self.assertIn("--status passed --merge target/verus-phases", blocks["verus-verify"])
        self.assertIn("name: verus-phase-${{ matrix.target }}-debug", blocks["verus-verify"])
        self.assertIn("name: verus-phase-${{ matrix.target }}-release", blocks["verus-verify"])
        self.assertIn("VERUS_QUALIFICATION_OUTPUT: evidence/verus/${{ matrix.target }}", blocks["verus-verify"])
        self.assertIn('"$VERUS_QUALIFICATION_OUTPUT/rockstream-debug" --help', blocks["verus-verify"])
        self.assertIn('"$VERUS_QUALIFICATION_OUTPUT/rockstream-release" --help', blocks["verus-verify"])
        self.assertIn("os: [ubuntu-latest, macos-15]", blocks["verus-consumer"])
        self.assertIn("run: cargo build --locked --release -p rockstream-cli", blocks["verus-consumer"])
        self.assertNotIn("cargo build --locked --release -p rockstream-cli", blocks["verus-verify"])
        runner = (ROOT / "scripts/run-verus-qualification.sh").read_text()
        self.assertIn('cargo build --workspace --locked ${TARGET_ARGS[@]+"${TARGET_ARGS[@]}"}', runner)
        self.assertIn('cargo build --workspace --locked --release ${TARGET_ARGS[@]+"${TARGET_ARGS[@]}"}', runner)

    def test_only_production_image_consumers_wait_for_the_image(self):
        workflow = (ROOT / ".github/workflows/ci.yml").read_text()
        blocks = dict(re.findall(r"^  ([\w-]+):\n(.*?)(?=^  [\w-]+:|\Z)", workflow, re.M | re.S))
        consumers = [name for name, block in blocks.items()
                     if "uses: ./.github/actions/load-candidate-image" in block]
        self.assertEqual(consumers, ["control-plane-ha"])
        self.assertEqual(re.findall(r"^    needs: (.+)$", blocks["gateway"], re.M), ["ci-policy"])
        self.assertIn("run: docker info", blocks["gateway"])
        self.assertIn("run: python3 scripts/ci-test-inventory.py run --job pr-gateway", blocks["gateway"])
        self.assertIn("image-id: ${{ needs.docker-build.outputs.image-id }}", blocks["control-plane-ha"])

    def test_lane_policy(self):
        cases = [
            ("pull_request", ["docs/implementation-plans/plan.md", "sign-offs/review.md"], "prose"),
            ("pull_request", ["ROADMAP.md"], "prose"),
            ("pull_request", ["docs/ci-test-accounting.md"], "full"),
            ("pull_request", ["README.md", "docs/guide.md"], "full"),
            ("pull_request", ["crates/rockstream-gateway/src/lib.rs"], "full"),
            ("pull_request", ["Cargo.lock"], "full"),
            ("pull_request", ["formal/verus/routing.rs"], "full"),
            ("pull_request", [".github/workflows/ci.yml"], "full"),
            ("pull_request", [], "full"),
            ("push", ["ROADMAP.md"], "full"),
            ("workflow_dispatch", ["sign-offs/notes.md"], "full"),
        ]
        for event, paths, scope in cases:
            with self.subTest(event=event, paths=paths):
                prose = scope == "prose"
                self.assertEqual(selection.selection(paths, event), {
                    "expensive": not prose, "scope": scope, "paths": paths,
                    "reason": "prose-only PR" if prose else "full qualification required",
                })

    def test_diff_failure_cannot_become_a_docs_exclusion(self):
        with tempfile.TemporaryDirectory() as tmp:
            event = Path(tmp) / "event.json"
            event.write_text(json.dumps({"pull_request": {"base": {"sha": "base"}, "draft": False}}))
            with patch.dict(os.environ, {"GITHUB_EVENT_NAME": "pull_request", "GITHUB_EVENT_PATH": str(event),
                                         "GITHUB_SHA": "candidate"}), \
                 patch.object(selection.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "git")):
                with self.assertRaises(subprocess.CalledProcessError):
                    selection.main()

    def test_image_identity_and_prerequisite_failures(self):
        for override, passed in (
            ({}, True), ({"MOCK_ID": "other-image"}, False),
            ({"MOCK_REV": "other-revision"}, False), ({"MOCK_FAIL": "info"}, False),
            ({"MOCK_FAIL": "load"}, False), ({"EXPECTED_IMAGE_ID": ""}, False),
        ):
            with self.subTest(override=override), tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                docker = root / "docker"
                docker.write_text(
                    "#!/usr/bin/env python3\nimport json, os, sys\na = sys.argv[1:]\n"
                    "with open('calls.jsonl', 'a') as f: f.write(json.dumps(a) + '\\n')\n"
                    "if a[0] == os.environ.get('MOCK_FAIL'): sys.exit(1)\n"
                    "if a[:2] == ['image', 'inspect']:\n"
                    "    print(os.environ.get('MOCK_ID', 'sha256:candidate') if a[3] == '{{.Id}}' "
                    "else os.environ.get('MOCK_REV', 'candidate'))\n"
                )
                docker.chmod(0o755)
                env = {**os.environ, "PATH": str(root) + os.pathsep + os.environ["PATH"],
                       "GITHUB_SHA": "candidate", "EXPECTED_IMAGE_ID": "sha256:candidate", **override}
                proc = subprocess.run(["bash", str(ROOT / "scripts/ci-load-image.sh")],
                                      cwd=root, env=env, capture_output=True, text=True)
                self.assertEqual(proc.returncode == 0, passed, proc.stderr)
                calls = [json.loads(line) for line in (root / "calls.jsonl").read_text().splitlines()]
                if passed:
                    self.assertEqual(calls, [
                        ["info"], ["load", "--input", "target/ci-image/candidate.tar"],
                        ["image", "inspect", "--format", "{{.Id}}", "rockstream:ci-candidate"],
                        ["image", "inspect", "--format", '{{index .Config.Labels "org.opencontainers.image.revision"}}', "rockstream:ci-candidate"],
                        ["tag", "rockstream:ci-candidate", "rockstream-tc-test:latest"],
                    ])
                    self.assertEqual((root / "target/ci-test-results/candidate-image.tsv").read_text(),
                                     "candidate\tsha256:candidate\n")
                else:
                    self.assertEqual([call for call in calls if call[0] == "tag"], [])
                    self.assertFalse((root / "target/ci-test-results/candidate-image.tsv").exists())


if __name__ == "__main__":
    unittest.main()
