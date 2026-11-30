#!/usr/bin/env python3
"""Advisory Cargo impact model; never an input to qualification or merge admission."""
from __future__ import annotations

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess

ROOT = Path(__file__).resolve().parents[1]
# Investigation candidates only. All other accounted PR jobs are held, including
# gateway, differential, simulation, HA and oracle cross-system safety coverage.
# Storage/SQL also produces independent post-ack ENOSPC evidence outside accounting.
REVIEW_POOL = {"pr-workspace", "pr-crates", "pr-ops"}
SHA = re.compile(r"[0-9a-f]{40}")


class FullFallback(ValueError):
    """An unmodelled input cannot support an omission proposal."""


def git(root, *args):
    return subprocess.run(["git", *args], cwd=root, check=True,
                          capture_output=True, timeout=15).stdout


def candidate_changes(root, base, revision):
    if not all(isinstance(s, str) and SHA.fullmatch(s) for s in (base, revision)):
        raise FullFallback("invalid_revision_identity")
    if git(root, "rev-parse", "HEAD").decode().strip() != revision:
        raise FullFallback("checkout_revision_mismatch")
    if git(root, "status", "--porcelain", "-z", "--untracked-files=all"):
        raise FullFallback("dirty_checkout")
    git(root, "merge-base", "--is-ancestor", base, revision)
    raw = git(root, "diff", "--name-status", "--no-renames", "--no-ext-diff",
              "--no-textconv", "-z", base, revision, "--")
    return parse_changes(raw)


def parse_changes(raw):
    if not raw or not raw.endswith(b"\0"):
        raise FullFallback("empty_or_incomplete_diff")
    fields = raw[:-1].decode("utf-8").split("\0")
    if len(fields) % 2:
        raise FullFallback("invalid_diff_records")
    changes = list(zip(fields[::2], fields[1::2]))
    if len({path for _, path in changes}) != len(changes):
        raise FullFallback("duplicate_diff_path")
    return sorted(changes, key=lambda item: item[1])


def graph(root, metadata):
    """Use declared local edges, not one feature-resolved dependency graph."""
    root = root.resolve()
    if metadata["version"] != 1 or Path(metadata["workspace_root"]).resolve() != root:
        raise FullFallback("unexpected_metadata_workspace")
    members = metadata["workspace_members"]
    packages = metadata["packages"]
    if (not members or len(set(members)) != len(members)
            or len(packages) != len(members) or {p["id"] for p in packages} != set(members)):
        raise FullFallback("incomplete_workspace_members")
    roots = {}
    names = set()
    for package in packages:
        name = package["name"]
        manifest = Path(package["manifest_path"])
        if (name in names or not manifest.is_absolute() or manifest.name != "Cargo.toml"
                or manifest.resolve() != manifest or not manifest.is_relative_to(root)):
            raise FullFallback("ambiguous_package_manifest")
        directory = manifest.parent.relative_to(root).as_posix()
        if (directory == "." or directory in roots
                or any(directory.startswith(p + "/") or p.startswith(directory + "/") for p in roots)):
            raise FullFallback("overlapping_package_roots")
        roots[directory] = name
        names.add(name)
    reverse = {name: set() for name in names}
    for package in packages:
        for dep in package["dependencies"]:
            # Include normal, dev, build, optional, renamed and target-specific edges.
            # Unknown local packages or ambiguously sourced workspace names fail closed.
            path = dep.get("path")
            if path is None:
                if dep["name"] in names or not dep.get("source"):
                    raise FullFallback("unresolved_local_dependency")
                continue
            local = Path(path)
            if (not local.is_absolute() or local.resolve() != local
                    or not local.is_relative_to(root)):
                raise FullFallback("unmodelled_local_dependency")
            provider = roots.get(local.relative_to(root).as_posix())
            if provider is None or provider != dep["name"]:
                raise FullFallback("unmodelled_local_dependency")
            reverse[provider].add(package["name"])
    return roots, reverse


def changed_packages(root, changes, roots):
    if not changes:
        raise FullFallback("empty_or_incomplete_diff")
    changed = set()
    for status, path in changes:
        # No rename inference: a rename includes a deletion and requires full CI.
        if status not in ("A", "M"):
            raise FullFallback("deletion_or_nonstandard_change")
        relative = PurePosixPath(path)
        if (relative.is_absolute() or ".." in relative.parts or relative.as_posix() != path
                or any(ord(ch) < 32 or ord(ch) == 127 for ch in path)):
            raise FullFallback("invalid_diff_path")
        parts = relative.parts
        # Only ordinary Rust source/test/benchmark files in known product crates.
        # Manifests, build scripts, fixtures, docs, contracts, proofs, CI, lockfiles,
        # vendored code and every other input remain unmodelled/global.
        if (len(parts) < 4 or parts[0] != "crates" or parts[2] not in ("src", "tests", "benches")
                or relative.suffix != ".rs"):
            raise FullFallback("global_or_unmodelled_path")
        name = roots.get("/".join(parts[:2]))
        local = root / path
        if not name or not local.is_file() or local.resolve() != local:
            raise FullFallback("unmodelled_package_or_file")
        changed.add(name)
    return changed


def closure(changed, reverse):
    affected = set(changed)
    pending = list(changed)
    while pending:
        for consumer in reverse[pending.pop()] - affected:
            affected.add(consumer)
            pending.append(consumer)
    return affected


def fallback(reason, jobs=None):
    return {"status": "full_fallback", "reason": reason,
            "changed_packages": [], "affected_packages": [],
            "graph_selected_pr_jobs": sorted(jobs) if jobs is not None else None,
            "graph_unaffected_pr_jobs": [], "review_candidate_pr_jobs": [],
            "review_candidate_target_ids": {},
            "hypothetical_retained_pr_jobs": sorted(jobs) if jobs is not None else None}


def analyze(root, changes, metadata, job_targets):
    """job_targets are exact live target IDs from the existing inventory policy."""
    roots, reverse = graph(root, metadata)
    changed = changed_packages(root, changes, roots)
    affected = closure(changed, reverse)
    if not job_targets or any(not targets for targets in job_targets.values()):
        raise FullFallback("missing_pr_target_ownership")
    selected = set()
    for job, targets in job_targets.items():
        if any(target.split("/", 1)[0] not in reverse for target in targets):
            raise FullFallback("unknown_target_package")
        if any(target.split("/", 1)[0] in affected for target in targets):
            selected.add(job)
    unaffected = set(job_targets) - selected
    candidates = unaffected & REVIEW_POOL
    return {
        "status": "modeled", "reason": "declared_cargo_graph_only",
        "changed_packages": sorted(changed), "affected_packages": sorted(affected),
        "reverse_dependencies": {name: sorted(reverse[name]) for name in sorted(reverse)},
        "graph_selected_pr_jobs": sorted(selected),
        "graph_unaffected_pr_jobs": sorted(unaffected),
        "review_candidate_pr_jobs": sorted(candidates),
        "review_candidate_target_ids": {job: sorted(job_targets[job]) for job in sorted(candidates)},
        "hypothetical_retained_pr_jobs": sorted(set(job_targets) - candidates),
    }


def load_inventory():
    spec = importlib.util.spec_from_file_location("ci_inventory", ROOT / "scripts/ci-test-inventory.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def job_targets_from_inventory(metadata, policy, inventory):
    if policy["schema_version"] != 1:
        raise FullFallback("unsupported_inventory_policy")
    packages, targets = inventory.inventory(metadata)
    owner = inventory.assignments(targets, packages, policy)
    # Reuse the actual job selection, including feature-specific target overrides
    # and supplemental targets. No hardcoded package-to-job mapping.
    return {job: [inventory.target_id(t["package"], t["kind"], t["name"])
                  for t in inventory.selected_targets(job, targets, owner, policy)]
            for job, spec in policy["jobs"].items() if spec["tier"] == "pull_request"}


def expected_pr_targets(targets, policy):
    """Record every accounted PR target with its declared feature/service context."""
    result = {}
    for job, ids in sorted(targets.items()):
        spec = policy["jobs"][job]
        result[job] = {
            key: {"features": spec.get("package_features", {}).get(key.split("/", 1)[0], spec.get("features", [])),
                  "services": spec.get("services", [])}
            for key in sorted(ids)
        }
    return result


def run_report(base, revision, out, event, head_revision=None):
    report = {"schema_version": 2, "mode": "shadow", "qualification_changed": False,
              "all_non_accounting_checks_retained": True, "event": event,
              "repository": os.environ.get("GITHUB_REPOSITORY"),
              "run_id": os.environ.get("GITHUB_RUN_ID"), "run_attempt": os.environ.get("GITHUB_RUN_ATTEMPT"),
              "head_revision": head_revision,
              "base": base, "revision": revision, "changes": [], "policy_sha256": None,
              "all_accounted_pr_jobs": None}
    jobs = None
    try:
        raw_policy = (ROOT / "scripts/ci-test-matrix.json").read_bytes()
        policy = json.loads(raw_policy)
        jobs = {job for job, spec in policy["jobs"].items() if spec["tier"] == "pull_request"}
        report["policy_sha256"] = hashlib.sha256(raw_policy).hexdigest()
        report["all_accounted_pr_jobs"] = sorted(jobs)
        if event not in ("pull_request", "local"):
            raise FullFallback("non_pr_event")
        changes = candidate_changes(ROOT, base, revision)
        report["changes"] = [{"status": s, "path": p} for s, p in changes]
        # Avoid any build, dependency download or full dependency resolution.
        metadata = json.loads(subprocess.run(
            ["cargo", "metadata", "--locked", "--offline", "--no-deps", "--format-version", "1"],
            cwd=ROOT, check=True, capture_output=True, timeout=30).stdout)
        targets = job_targets_from_inventory(metadata, policy, load_inventory())
        if git(ROOT, "rev-parse", "HEAD").decode().strip() != revision or git(
                ROOT, "status", "--porcelain", "-z", "--untracked-files=all"):
            raise FullFallback("checkout_changed_during_analysis")
        prediction = analyze(ROOT, changes, metadata, targets)
        report["expected_pr_targets"] = expected_pr_targets(targets, policy)
        report["known_limitations"] = policy["known_limitations"]
        report.update(prediction)
    except FullFallback as exc:
        report.update(fallback(str(exc), jobs))
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
        # Don't publish exception text or captured Cargo/Git output in public CI.
        report.update(fallback("metadata_diff_or_inventory_unavailable", jobs))
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(f"CI shadow impact: {report['status']} ({report['reason']}); "
          f"{len(report['review_candidate_pr_jobs'])} review-only job candidates; qualification unchanged")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base")
    parser.add_argument("--revision")
    parser.add_argument("--out", type=Path, default=ROOT / "target/ci-impact-shadow.json")
    args = parser.parse_args()
    event = os.environ.get("GITHUB_EVENT_NAME", "local")
    base, revision = args.base, args.revision
    head_revision = None
    if event == "pull_request":
        try:
            pr = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())["pull_request"]
            base, head_revision = pr["base"]["sha"], pr["head"]["sha"]
            revision = os.environ["GITHUB_SHA"]
        except (OSError, ValueError, KeyError, TypeError):
            base, revision, head_revision = None, None, None
    run_report(base, revision, args.out, event, head_revision)


if __name__ == "__main__":
    main()
