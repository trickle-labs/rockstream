#!/usr/bin/env python3
"""Negative controls for the isolated sccache pilot, no Rust or network required."""
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("pilot", Path(__file__).with_name("ci-sccache-pilot.py"))
pilot = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pilot)


class PilotTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.work = self.root / "work"
        self.work.mkdir()

    def test_environment_isolates_compiler_cache(self):
        env = pilot.clean_environment({"SCCACHE_BUCKET": "remote", "SCCACHE_GHA_ENABLED": "true",
                                       "SCCACHE_DIR": "other", "RUSTC_WRAPPER": "other",
                                       "RUSTC_WORKSPACE_WRAPPER": "other", "CARGO_ENCODED_RUSTFLAGS": "other",
                                       "CARGO_INCREMENTAL": "1", "HOME": "/fixture"})
        self.assertEqual(env, {"HOME": "/fixture", **pilot.BUILD_ENV})

    def test_reject_untrusted_event_ref_repository_and_attempt(self):
        env = {"GITHUB_REPOSITORY": pilot.REPO, "GITHUB_EVENT_NAME": "workflow_dispatch",
               "GITHUB_REF": "refs/heads/main", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_SHA": "a" * 40,
               "GITHUB_RUN_ID": "7"}
        for key, val in (("GITHUB_EVENT_NAME", "pull_request"), ("GITHUB_REF", "refs/heads/other"),
                         ("GITHUB_REPOSITORY", "fork/repo"), ("GITHUB_RUN_ATTEMPT", "2")):
            with self.subTest(key=key), patch.object(pilot, "command") as command:
                with self.assertRaisesRegex(ValueError, "manual dispatch"):
                    pilot.context(self.root, {**env, key: val})
                command.assert_not_called()
        with patch.object(pilot.platform, "system", return_value="Linux"), patch.object(
                pilot.platform, "machine", return_value="x86_64"), patch.object(
                pilot, "command", side_effect=[("a" * 40 + "\n", 0), ("", 0)]):
            self.assertEqual(pilot.context(self.root, env), {"repository": pilot.REPO, "revision": "a" * 40,
                                                           "run_id": "7", "run_attempt": "1"})

    def suite(self, *names):
        return [{"type": "test", "event": "ok", "name": n} for n in names] + [
            {"type": "suite", "event": "ok", "passed": len(names), "failed": 0,
             "ignored": 0, "measured": 0, "filtered_out": 0}]

    def test_exact_case_evidence(self):
        listing = "b: test\na: test\n2 tests, 0 benchmarks\n"
        events = self.suite("a", "b")
        encode = lambda xs: "\n".join(json.dumps(e) for e in xs)
        self.assertEqual(pilot.cases(listing, encode(events)), ["a", "b"])
        for bad in (self.suite("a"), self.suite("a", "a"),
                    [{**events[0], "event": "ignored"}, *events[1:]],
                    [{**events[0], "stdout": "SKIP: unavailable"}, *events[1:]],
                    [*events[:-1], {**events[-1], "filtered_out": 1}], events[:-1]):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                pilot.cases(listing, encode(bad))
        with self.assertRaises(ValueError):
            pilot.cases("", encode(self.suite()))

    def test_actual_archive_round_trip_and_digest(self):
        cache = self.work / "cache"
        (cache / "ab").mkdir(parents=True)
        (cache / "ab/item").write_bytes(b"compiler output")
        (cache / "other").write_bytes(b"entry")
        archive = self.work / "cache.tar"
        digest = pilot.pack(cache, archive)
        dest = self.work / "restored"
        with self.assertRaisesRegex(ValueError, "digest or size"):
            pilot.restore(archive, dest, "0" * 64)
        self.assertFalse(dest.exists())
        pilot.restore(archive, dest, digest)
        self.assertEqual({p.relative_to(dest).as_posix(): p.read_bytes() for p in dest.rglob("*") if p.is_file()},
                         {"ab/item": b"compiler output", "other": b"entry"})
        with self.assertRaises(FileExistsError):
            pilot.restore(archive, dest, digest)

    def test_unsafe_archive_rejected_before_extraction(self):
        archive = self.work / "cache.tar"
        dest = self.work / "restore"
        for kind in ("traversal", "symlink", "duplicate"):
            with tarfile.open(archive, "w") as tar:
                names = ["../escape"] if kind == "traversal" else ["entry", "entry"] if kind == "duplicate" else ["link"]
                for name in names:
                    member = tarfile.TarInfo(name)
                    if kind == "symlink":
                        member.type, member.linkname = tarfile.SYMTYPE, "../escape"
                        tar.addfile(member)
                    else:
                        member.size = 1
                        tar.addfile(member, io.BytesIO(b"x"))
            with self.subTest(kind=kind), self.assertRaisesRegex(ValueError, "unsafe or duplicate"):
                pilot.restore(archive, dest, pilot.digest(archive))
            self.assertFalse(dest.exists())
            self.assertFalse((self.work / "escape").exists())

    def test_size_limit_and_symlink_source(self):
        cache = self.work / "cache"
        cache.mkdir()
        (cache / "x").write_bytes(b"12345")
        archive = self.work / "cache.tar"
        with patch.object(pilot, "MAX_BYTES", 4), self.assertRaisesRegex(ValueError, "size or entry bound"):
            pilot.pack(cache, archive)
        (cache / "link").symlink_to(cache / "x")
        with self.assertRaisesRegex(ValueError, "unsupported cache entry"):
            pilot.pack(cache, archive)

    def test_comparison_exact_results_and_no_hits(self):
        rows = [{"target": f"{p}/test:{t}", "case_ids": [f"{p}::test/{t}::test"], "build_seconds": 15}
                for p, t in pilot.WORKLOADS]
        warm = [{**row, "build_seconds": 5} for row in rows]
        stats = {"stats": {"cache_hits": {"counts": {"Rust": 7}}, "cache_misses": {"counts": {"Rust": 2}}}}
        self.assertEqual(pilot.compare(rows, rows, warm, stats), {"status": "observed_hits", "case_ids_match": True,
                         "hits": {"Rust": 7}, "misses": {"Rust": 2}, "baseline_build_seconds": 30,
                         "warm_build_seconds": 10, "build_seconds_difference": 20})
        stats["stats"]["cache_hits"]["counts"] = {}
        self.assertEqual(pilot.compare(rows, rows, warm, stats)["status"], "no_hits")
        with self.assertRaisesRegex(ValueError, "case identities differ"):
            pilot.compare(rows, rows, [{**warm[0], "case_ids": ["other"]}, warm[1]], stats)
        stats["stats"]["cache_hits"]["counts"] = {"Rust": -1}
        with self.assertRaisesRegex(ValueError, "invalid cache counters"):
            pilot.compare(rows, rows, warm, stats)

    def test_build_invokes_exact_workload_and_fresh_target(self):
        calls = []
        def command(args, root, env, timeout=900):
            calls.append((list(args), root, env.get("CARGO_TARGET_DIR")))
            if args[0] == "cargo":
                pkg, name = args[-3], args[-1]
                exe = self.work / "build" / name
                exe.parent.mkdir(exist_ok=True)
                exe.touch()
                return json.dumps({"reason": "compiler-artifact", "executable": str(exe), "profile": {"test": True},
                                   "target": {"kind": ["test"], "name": name,
                                              "src_path": str(self.root / "crates" / pkg / "tests" / f"{name}.rs")}}), 8
            if args[1] == "--list":
                return "case: test\n", 1
            return "\n".join(json.dumps(e) for e in self.suite("case")), 2
        with patch.object(pilot, "command", side_effect=command):
            result = pilot.build(self.root, self.work, {})
        self.assertEqual(result, [{"target": f"{p}/test:{t}", "case_ids": [f"{p}::test/{t}::case"],
                                  "build_seconds": 8, "test_seconds": 2} for p, t in pilot.WORKLOADS])
        self.assertEqual([args for args, _, _ in calls if args[0] == "cargo"], [
            ["cargo", "test", "--locked", "--offline", "--no-run", "--message-format=json", "-p", p, "--test", t]
            for p, t in pilot.WORKLOADS])
        self.assertFalse((self.work / "build").exists())
        (self.work / "build").mkdir()
        with self.assertRaisesRegex(ValueError, "fresh target"):
            pilot.build(self.root, self.work, {})


if __name__ == "__main__":
    unittest.main()
