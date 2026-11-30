#!/usr/bin/env python3
"""Manual, isolated compiler-cache experiment; not qualification evidence."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import platform
import re
import shutil
import subprocess
import tarfile
import time

REPO = "trickle-labs/rockstream"
VERSION = "0.18.0"
ASSET = f"sccache-v{VERSION}-x86_64-unknown-linux-musl"
ASSET_SHA256 = "45f1447fbe231e3037bde351ef70677dd212216c8d62ae7ca409fecc4d6acc89"
MAX_BYTES = 2 * 1024**3
MAX_ARCHIVE = MAX_BYTES + 32 * 1024**2
WORKLOADS = (("rockstream-types", "canonical_type_tests"),
             ("rockstream-plan", "virtual_bucket_routing_tests"))
BUILD_ENV = {"CARGO_INCREMENTAL": "0", "CARGO_PROFILE_TEST_DEBUG": "0",
             "CARGO_BUILD_JOBS": "2", "RUSTFLAGS": "-D warnings", "RUSTC_BOOTSTRAP": "1"}
SHA = re.compile(r"[0-9a-f]{40}")
SKIP = re.compile(r"(?im)^\s*(?:SKIP\b|SKIPPING\b|.*\bSKIP:\s*)")


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def command(args, root, env, timeout=900):
    started = time.monotonic()
    result = subprocess.run([str(a) for a in args], cwd=root, env=env, text=True,
                            capture_output=True, timeout=timeout)
    if result.returncode:
        print(result.stderr[-4000:], flush=True)
        raise ValueError(f"command failed ({result.returncode}): {args[0]}")
    return result.stdout, round(time.monotonic() - started, 3)


def context(root, env):
    require(env.get("GITHUB_REPOSITORY") == REPO and env.get("GITHUB_EVENT_NAME") == "workflow_dispatch"
            and env.get("GITHUB_REF") == "refs/heads/main" and env.get("GITHUB_RUN_ATTEMPT") == "1",
            "pilot requires first-attempt manual dispatch on Rockstream main")
    require(platform.system() == "Linux" and platform.machine() == "x86_64", "unsupported pilot runner")
    revision = env.get("GITHUB_SHA", "")
    require(SHA.fullmatch(revision) and env.get("GITHUB_RUN_ID", "").isdigit(), "invalid run identity")
    require(command(["git", "rev-parse", "HEAD"], root, env)[0].strip() == revision,
            "checkout revision mismatch")
    require(not command(["git", "status", "--porcelain", "--untracked-files=all"], root, env)[0],
            "dirty checkout")
    return {"repository": REPO, "revision": revision, "run_id": env["GITHUB_RUN_ID"], "run_attempt": "1"}


def clean_environment(env):
    result = {k: v for k, v in env.items() if not k.startswith("SCCACHE_") and k not in {
        "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER", "CARGO_BUILD_RUSTC_WRAPPER",
        "CARGO_BUILD_RUSTC_WORKSPACE_WRAPPER", "CARGO_ENCODED_RUSTFLAGS"}}
    result.update(BUILD_ENV)
    return result


def install(root, work, env):
    archive = work / "sccache-download.tar.gz"
    url = f"https://github.com/mozilla/sccache/releases/download/v{VERSION}/{ASSET}.tar.gz"
    command(["curl", "--fail", "--location", "--proto", "=https", "--proto-redir", "=https",
             "--retry", "2", "--max-time", "120", "--output", archive, url], root, env, 180)
    require(digest(archive) == ASSET_SHA256, "sccache release checksum mismatch")
    binary = work / "sccache"
    with tarfile.open(archive, "r:gz") as tar:
        member = tar.getmember(f"{ASSET}/sccache")
        require(member.isfile() and 0 < member.size <= 100 * 1024**2, "invalid release binary")
        with tar.extractfile(member) as src, binary.open("xb") as dst:
            shutil.copyfileobj(src, dst)
    binary.chmod(0o700)
    require(command([binary, "--version"], root, env)[0].strip() == f"sccache {VERSION}", "unexpected sccache version")
    archive.unlink()
    return binary


def compatibility(root, work, env, identity):
    return {**identity, "root": str(root), "target": str(work / "build"),
            "cargo_home": str(Path(env.get("CARGO_HOME", Path.home() / ".cargo")).resolve()),
            "image_os": env.get("ImageOS"), "image_version": env.get("ImageVersion"),
            "machine": platform.machine(), "rustc": command(["rustc", "-vV"], root, env)[0].strip(),
            "cargo": command(["cargo", "--version"], root, env)[0].strip(),
            "lock_sha256": digest(root / "Cargo.lock"), "sccache_sha256": ASSET_SHA256,
            "build_env": BUILD_ENV, "workloads": [list(x) for x in WORKLOADS]}


def cases(listing, output):
    listed = [line[:-6] for line in listing.splitlines() if line.endswith(": test")]
    require(bool(listed) and len(set(listed)) == len(listed), "empty or duplicate discovered cases")
    events = [json.loads(line) for line in output.splitlines() if line.strip()]
    terminal = [e for e in events if e.get("type") == "test" and e.get("event") != "started"]
    require(all(e.get("event") == "ok" and not SKIP.search(e.get("stdout") or "") for e in terminal),
            "nonpassing or skipped case")
    require(sorted(e["name"] for e in terminal) == sorted(listed), "case identity mismatch")
    suites = [e for e in events if e.get("type") == "suite" and e.get("event") != "started"]
    require(len(suites) == 1 and suites[0].get("event") == "ok" and suites[0].get("passed") == len(listed)
            and all(suites[0].get(k) == 0 for k in ("failed", "ignored", "measured", "filtered_out")),
            "incomplete suite evidence")
    return sorted(listed)


def build(root, work, env):
    target_dir = work / "build"
    require(not target_dir.exists(), "pilot must use a fresh target directory")
    env = {**env, "CARGO_TARGET_DIR": str(target_dir)}
    rows = []
    for package, target in WORKLOADS:
        raw, elapsed = command(["cargo", "test", "--locked", "--offline", "--no-run", "--message-format=json",
                                "-p", package, "--test", target], root, env)
        entries = [json.loads(line) for line in raw.splitlines() if line.strip()]
        expected_source = root / "crates" / package / "tests" / f"{target}.rs"
        executables = {Path(e["executable"]).resolve() for e in entries
                       if e.get("reason") == "compiler-artifact" and e.get("executable")
                       and e.get("profile", {}).get("test") and e.get("target", {}).get("kind") == ["test"]
                       and e["target"]["name"] == target and Path(e["target"]["src_path"]).resolve() == expected_source}
        require(len(executables) == 1, "unexpected Cargo test executable identity")
        executable = executables.pop()
        require(executable.is_relative_to(target_dir) and executable.is_file(), "test executable outside pilot target")
        cwd = root / "crates" / package
        listing, _ = command([executable, "--list"], cwd, env, 60)
        output, test_seconds = command([executable, "-Z", "unstable-options", "--format", "json", "--test-threads=1"], cwd, env, 120)
        rows.append({"target": f"{package}/test:{target}", "case_ids": [f"{package}::test/{target}::{c}" for c in cases(listing, output)],
                     "build_seconds": elapsed, "test_seconds": test_seconds})
    shutil.rmtree(target_dir)
    return rows


def cached_build(root, work, env, binary, readonly):
    config = work / "sccache.conf"
    config.write_text("")
    env = {**env, "SCCACHE_CONF": str(config), "SCCACHE_DIR": str(work / "cache"),
           "SCCACHE_CACHE_SIZE": "2G", "SCCACHE_LOCAL_RW_MODE": "READ_ONLY" if readonly else "READ_WRITE",
           "SCCACHE_SERVER_PORT": "4227", "SCCACHE_IDLE_TIMEOUT": "0", "RUSTC_WRAPPER": str(binary)}
    command([binary, "--start-server"], root, env, 30)
    try:
        command([binary, "--zero-stats"], root, env, 30)
        rows = build(root, work, env)
        stats = json.loads(command([binary, "--show-stats", "--stats-format=json"], root, env, 30)[0])
        require(stats["version"] == VERSION, "unexpected cache server version")
        return rows, stats
    finally:
        command([binary, "--stop-server"], root, env, 30)


def pack(cache, archive):
    files = []
    for p in sorted(cache.rglob("*")):
        require(not p.is_symlink() and (p.is_dir() or p.is_file()), "unsupported cache entry")
        if p.is_file():
            files.append(p)
    require(0 < len(files) <= 20000 and sum(p.stat().st_size for p in files) <= MAX_BYTES, "cache size or entry bound exceeded")
    with tarfile.open(archive, "w", dereference=True) as tar:
        for p in files:
            tar.add(p, arcname=p.relative_to(cache).as_posix(), recursive=False)
    require(archive.stat().st_size <= MAX_ARCHIVE, "cache archive exceeds size bound")
    return digest(archive)


def restore(archive, cache, expected):
    require(archive.stat().st_size <= MAX_ARCHIVE and re.fullmatch(r"[0-9a-f]{64}", expected)
            and digest(archive) == expected, "cache archive digest or size mismatch")
    with tarfile.open(archive, "r:") as tar:
        members = tar.getmembers()
        require(0 < len(members) <= 20000 and sum(m.size for m in members) <= MAX_BYTES, "cache size or entry bound exceeded")
        names = set()
        for m in members:
            p = PurePosixPath(m.name)
            require(m.isfile() and not p.is_absolute() and p.as_posix() == m.name and p.parts
                    and ".." not in p.parts and m.name not in names and m.size >= 0,
                    "unsafe or duplicate cache entry")
            names.add(m.name)
        cache.mkdir(exist_ok=False)
        for m in members:
            out = cache / m.name
            out.parent.mkdir(parents=True, exist_ok=True)
            with tar.extractfile(m) as src, out.open("xb") as dst:
                shutil.copyfileobj(src, dst)


def compare(seed, baseline, warm, stats):
    def identities(rows):
        return [(row["target"], row["case_ids"]) for row in rows]
    require(identities(seed) == identities(baseline) == identities(warm), "pilot exact case identities differ")
    require(len(warm) == len(WORKLOADS) and all(row["case_ids"] for row in warm), "incomplete pilot workloads")
    hits = stats["stats"]["cache_hits"]["counts"]
    misses = stats["stats"]["cache_misses"]["counts"]
    require(all(type(v) is int and v >= 0 for v in [*hits.values(), *misses.values()]), "invalid cache counters")
    cold_seconds = sum(r["build_seconds"] for r in baseline)
    warm_seconds = sum(r["build_seconds"] for r in warm)
    return {"status": "observed_hits" if sum(hits.values()) else "no_hits",
            "case_ids_match": True, "hits": hits, "misses": misses,
            "baseline_build_seconds": cold_seconds, "warm_build_seconds": warm_seconds,
            "build_seconds_difference": cold_seconds - warm_seconds}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("seed", "reuse"))
    parser.add_argument("--input", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    env = clean_environment(os.environ)
    identity = context(root, env)
    work = Path(env["RUNNER_TEMP"]).resolve() / "rockstream-sccache-pilot"
    work.mkdir(exist_ok=False)
    out = work / "out"
    out.mkdir()
    report = {"schema_version": 1, "phase": args.phase, "qualification_evidence": False,
              "status": "failed", **identity}
    try:
        require(shutil.disk_usage(work).free >= 10 * 1024**3, "insufficient pilot disk reserve")
        binary = install(root, work, env)
        fingerprint = compatibility(root, work, env, identity)
        require(fingerprint["image_os"] and fingerprint["image_version"], "missing hosted image identity")
        report["compatibility"] = fingerprint
        _, report["fetch_seconds"] = command(["cargo", "fetch", "--locked", "--target", "x86_64-unknown-linux-gnu"], root, env, 600)
        if args.phase == "seed":
            (work / "cache").mkdir()
            report["rows"], report["sccache_stats"] = cached_build(root, work, env, binary, False)
            started = time.monotonic()
            report["cache_sha256"] = pack(work / "cache", out / "cache.tar")
            report["archive_bytes"] = (out / "cache.tar").stat().st_size
            report["pack_seconds"] = round(time.monotonic() - started, 3)
            with open(env["GITHUB_OUTPUT"], "a") as stream:
                stream.write(f"cache_sha256={report['cache_sha256']}\n")
            report["status"] = "seeded"
        else:
            require(args.input is not None, "reuse requires same-run seed artifact")
            seed = json.loads((args.input / "seed.json").read_text())
            require(seed["status"] == "seeded" and seed["compatibility"] == fingerprint
                    and seed["cache_sha256"] == env.get("EXPECTED_CACHE_SHA256"), "seed compatibility or provenance mismatch")
            report["baseline"] = build(root, work, env)
            started = time.monotonic()
            restore(args.input / "cache.tar", work / "cache", env["EXPECTED_CACHE_SHA256"])
            report["restore_seconds"] = round(time.monotonic() - started, 3)
            report["warm"], report["sccache_stats"] = cached_build(root, work, env, binary, True)
            report.update(compare(seed["rows"], report["baseline"], report["warm"], report["sccache_stats"]))
    except (OSError, KeyError, ValueError, TypeError, subprocess.SubprocessError, tarfile.TarError) as exc:
        report["error"] = str(exc)[:500]
        raise
    finally:
        (out / f"{args.phase}.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(f"Pilot {args.phase}: {report['status']}; not qualification evidence", flush=True)


if __name__ == "__main__":
    main()
