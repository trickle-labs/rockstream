#!/usr/bin/env python3
"""Compare shadow predictions with completed CI evidence. Never authorizes omissions."""
from __future__ import annotations

import argparse
from collections import Counter
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import tempfile

REPO = "trickle-labs/rockstream"
# Accounting job -> (Actions display name, accounting artifact suffix).
JOBS = {"pr-" + shard: (f"Check tests ({shard})", shard) for shard in
        ("workspace", "crates", "ops", "storage-sql", "gateway-components", "sim-unit", "oracle", "gateway")}
JOBS.update({"pr-sim": ("Check tests (sim-integration)", "sim-integration"),
             "pr-ha": ("Control-plane HA smoke", "ha"),
             "pr-postgres-differential": ("PostgreSQL 18.0 differential integration", "postgres-differential")})
REVIEW = {"pr-workspace", "pr-crates", "pr-ops"}  # storage-sql has separate ENOSPC evidence
REQUIRED = {"Check", "Select qualification lane", "Check quality", "Version / tag alignment",
            "Formal verify (M1–M4, M6–M7)", "Docker image (release binary)",
            "Nexmark regression gate", "Performance-regression gate (ops/storage/runtime/control)",
            "Verus verify and qualify (VS6) (ubuntu-latest, x86_64-unknown-linux-gnu)",
            "Verus verify and qualify (VS6) (macos-14, aarch64-apple-darwin)"}
OUTCOMES = {"passed", "failed", "limitation", "unexpected_skip", "not_run", "not_selected"}
SHA = re.compile(r"[0-9a-f]{40}")
SPEC = importlib.util.spec_from_file_location("metrics", Path(__file__).with_name("ci-run-metrics.py"))
metrics = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(metrics)


class Inconclusive(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise Inconclusive(reason)


def unique(values):
    require(isinstance(values, list) and all(isinstance(v, str) for v in values)
            and len(set(values)) == len(values), "invalid_or_duplicate_ids")
    return set(values)


def check_run(run, pages, shadow, selection):
    require(run["repository"]["full_name"] == REPO and run["event"] == "pull_request"
            and run["name"] == "CI" and run["path"] == ".github/workflows/ci.yml"
            and run["status"] == "completed" and isinstance(run["conclusion"], str),
            "not_completed_primary_pr_ci")
    # Partial reruns can reuse old artifacts/jobs. Deliberately reject all reruns in v1.
    require(type(run["id"]) is int and run["id"] > 0 and run["run_attempt"] == 1,
            "unsupported_run_attempt")
    identity = {"repository": REPO, "run_id": str(run["id"]), "run_attempt": "1"}
    require(all(shadow.get(k) == v for k, v in identity.items())
            and shadow["head_revision"] == run["head_sha"]
            and SHA.fullmatch(run["head_sha"]) and SHA.fullmatch(shadow["revision"])
            and SHA.fullmatch(shadow["base"]), "shadow_run_identity_mismatch")
    require(shadow["schema_version"] == 2 and shadow["mode"] == "shadow"
            and shadow["qualification_changed"] is False
            and shadow["all_non_accounting_checks_retained"] is True
            and shadow["event"] == "pull_request", "unsupported_shadow_report")
    require(selection["revision"] == shadow["revision"] and selection["scope"] == "full"
            and selection["expensive"] is True and selection.get("deferred", False) is False,
            "not_full_ready_candidate")
    timings = metrics.report(pages)  # complete pagination, unique IDs, measured seconds
    raw = [job for page in (pages if isinstance(pages, list) else [pages]) for job in page["jobs"]]
    require(all(job["run_id"] == run["id"] and job["run_attempt"] == 1
                and job["head_sha"] == run["head_sha"] and job["workflow_name"] == "CI"
                for job in raw), "mixed_job_run_identity")
    by_name = {row["name"]: row for row in timings["jobs"]}
    require(len(by_name) == len(raw) and REQUIRED.issubset(by_name)
            and all(name in by_name for name, _ in JOBS.values()), "missing_or_duplicate_workflow_jobs")
    return identity, timings, by_name


def check_prediction(shadow):
    universe = unique(shadow["all_accounted_pr_jobs"])
    require(universe == set(JOBS), "unsupported_accounting_job_universe")
    candidates = unique(shadow["review_candidate_pr_jobs"])
    selected = unique(shadow["graph_selected_pr_jobs"])
    unaffected = unique(shadow["graph_unaffected_pr_jobs"])
    require(selected.isdisjoint(unaffected) and selected | unaffected == universe
            and candidates == unaffected & REVIEW
            and unique(shadow["hypothetical_retained_pr_jobs"]) == universe - candidates,
            "inconsistent_shadow_partition")
    expected = shadow["expected_pr_targets"]
    require(set(expected) == universe and all(isinstance(t, dict) and t for t in expected.values()),
            "missing_expected_target_ownership")
    require(shadow["review_candidate_target_ids"] == {job: sorted(expected[job]) for job in sorted(candidates)},
            "candidate_target_ids_mismatch")
    require(re.fullmatch(r"[0-9a-f]{64}", shadow["policy_sha256"]), "missing_policy_digest")
    return candidates, expected


def check_accounting(report, identity, shadow, job, expected):
    require(report["schema_version"] == 1 and report["tier"] == "pull_request"
            and report["job"] == job and report["revision"] == shadow["revision"]
            and report["policy_sha256"] == shadow["policy_sha256"]
            and all(report.get(k) == v for k, v in identity.items()), "accounting_identity_mismatch")
    counts = Counter({k: 0 for k in OUTCOMES})
    observed, cases, failures, limitations = set(), set(), [], []
    incomplete = False
    for target in report["targets"]:
        pkg, kind, name = (target[k] for k in ("package", "kind", "name"))
        target_id = f"{pkg}/{kind}:{name}"
        require(target_id not in observed and target_id in expected, "unexpected_or_duplicate_target")
        observed.add(target_id)
        require(all(unique(target[k]) == unique(expected[target_id][k]) for k in ("features", "services")),
                "target_feature_or_service_mismatch")
        status = target["status"]
        require(status in ("passed", "no_cases", "failed", "blocked"), "unknown_target_status")
        tests = target["tests"]
        require(isinstance(tests, list), "invalid_case_list")
        if status == "no_cases":
            require(kind in ("lib", "bin") and not tests, "invalid_no_cases_target")
        if status in ("failed", "blocked"):
            incomplete = True
        if status == "passed":
            require(bool(tests), "passing_target_without_cases")
        for case in tests:
            cid, outcome = case["id"], case["outcome"]
            prefix = f"{pkg}::{kind}/{name}::"
            require(isinstance(cid, str) and cid.startswith(prefix) and len(cid) > len(prefix)
                    and cid not in cases and outcome in OUTCOMES, "invalid_or_duplicate_case")
            cases.add(cid)
            counts[outcome] += 1
            if outcome in ("failed", "unexpected_skip"):
                failures.append(cid)
            if outcome in ("not_run", "not_selected"):
                incomplete = True
            if outcome == "limitation":
                require(cid in shadow["known_limitations"]
                        and case["reason"] == shadow["known_limitations"][cid], "unrecognized_limitation")
                limitations.append(cid)
    require(observed == set(expected), "missing_expected_targets")
    require(report["counts"] == dict(counts), "case_counts_mismatch")
    status = report["status"]
    require(status in ("passed", "passed_with_limitations", "failed") and isinstance(report["errors"], list),
            "invalid_accounting_status")
    if status == "failed":
        require(bool(report["errors"]), "failed_accounting_without_errors")
    else:
        require(not report["errors"] and not failures and not incomplete and counts["passed"] > 0
                and (status == "passed_with_limitations") == bool(limitations), "incomplete_or_inconsistent_pass")
    return {"accounting_status": status, "target_count": len(observed), "case_counts": dict(counts),
            "failed_case_ids": sorted(failures), "limitation_case_ids": sorted(limitations)}


def compare(run, pages, shadow, selection, reports):
    run = run if isinstance(run, dict) else {}
    shadow = shadow if isinstance(shadow, dict) else {}
    result = {"schema_version": 1, "mode": "shadow_comparison", "qualification_changed": False,
              "run_id": run.get("id"), "run_attempt": run.get("run_attempt"), "revision": shadow.get("revision"),
              "status": "inconclusive", "reason": None, "jobs": {}, "counterexample_jobs": [],
              "full_runner_seconds": None, "candidate_runner_seconds": None, "candidate_runner_fraction": None}
    try:
        identity, timings, by_name = check_run(run, pages, shadow, selection)
        if shadow["status"] == "full_fallback":
            require(shadow["review_candidate_pr_jobs"] == [] and shadow["review_candidate_target_ids"] == {},
                    "fallback_contains_proposals")
            result.update(status="no_proposal", reason="shadow_full_fallback")
            return result
        require(shadow["status"] == "modeled", "unknown_shadow_status")
        candidates, expected = check_prediction(shadow)
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        result["reason"] = str(exc) if isinstance(exc, Inconclusive) else "malformed_or_incomplete_inputs"
        return result
    for job, (name, _) in sorted(JOBS.items()):
        row = by_name[name]
        item = {"review_candidate": job in candidates, "job_status": row["status"],
                "execution_seconds": row["execution_seconds"], "status": "inconclusive"}
        result["jobs"][job] = item
        try:
            require(job in reports, "missing_accounting_artifact")
            observed = check_accounting(reports[job], identity, shadow, job, expected[job])
            item.update(observed)
            if row["status"] == "failure":
                # A job failure is a counterexample to deferral, not necessarily a product regression.
                item["status"] = "observed_failure"
                if job in candidates:
                    result["counterexample_jobs"].append(job)
            elif row["status"] == "success" and observed["accounting_status"] != "failed" and row["execution_seconds"] is not None:
                item["status"] = "observed_pass"
            else:
                item["reason"] = "nonterminal_cancelled_skipped_or_inconsistent_job"
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            item["reason"] = str(exc) if isinstance(exc, Inconclusive) else "malformed_accounting_artifact"
    if result["counterexample_jobs"]:
        result.update(status="counterexample", reason="would_defer_failed_job")
    elif (run["conclusion"] == "success" and not timings["missing_or_invalid_timing_job_ids"]
          and all(row["status"] == ("skipped" if name == "Version / tag alignment" else "success")
                  for name, row in by_name.items())
          and all(item["status"] == "observed_pass" for item in result["jobs"].values())):
        full = timings["execution_seconds"]["sum"]
        candidate = sum(result["jobs"][job]["execution_seconds"] for job in candidates)
        if full > 0:
            result.update(status="observed_green" if candidates else "no_proposal", reason="complete_full_ci_observation",
                          full_runner_seconds=full, candidate_runner_seconds=candidate,
                          candidate_runner_fraction=candidate / full)
    else:
        result["reason"] = "full_ci_not_green_or_evidence_incomplete"
    return result


def gh(*args):
    return subprocess.run(["gh", *args], check=True, capture_output=True, timeout=90).stdout


def collect(run_id, bundle):
    """Read only; preserve raw JSON in a new directory for reproducible comparison."""
    bundle.mkdir(parents=True, exist_ok=False)
    prefix = f"repos/{REPO}/actions/runs/{run_id}"
    run = json.loads(gh("api", prefix))
    (bundle / "run.json").write_text(json.dumps(run))
    if run.get("status") != "completed" or run.get("run_attempt") != 1:
        return
    (bundle / "jobs.json").write_bytes(gh("api", prefix + "/attempts/1/jobs?per_page=100", "--paginate", "--slurp"))
    files = [("ci-impact-shadow", "ci-impact-shadow.json", "shadow.json"),
             ("ci-selection", "ci-selection.json", "selection.json")]
    files += [(f"ci-test-accounting-{suffix}", f"{job}.json", f"{job}.json") for job, (_, suffix) in JOBS.items()]
    for artifact, filename, destination in files:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            try:
                gh("run", "download", str(run_id), "--repo", REPO, "--name", artifact, "--dir", directory)
                paths = list(root.rglob(filename))
                if len(paths) == 1 and paths[0].is_file() and not paths[0].is_symlink():
                    (bundle / destination).write_bytes(paths[0].read_bytes())
            except (OSError, subprocess.SubprocessError):
                continue  # absent artifact is inconclusive, never a pass


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def compare_bundle(bundle):
    run, pages, shadow, selection = (read_json(bundle / name) for name in
                                    ("run.json", "jobs.json", "shadow.json", "selection.json"))
    reports = {job: data for job in JOBS if (data := read_json(bundle / f"{job}.json")) is not None}
    return compare(run or {}, pages, shadow or {}, selection or {}, reports)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--run-id", type=int, help="Collect first-attempt artifacts via authenticated gh into a new bundle")
    args = parser.parse_args()
    if args.run_id is not None:
        if args.run_id <= 0:
            parser.error("run ID must be positive")
        try:
            collect(args.run_id, args.bundle)
        except (OSError, ValueError, subprocess.SubprocessError):
            parser.error("unable to collect run metadata into a new bundle")
    print(json.dumps(compare_bundle(args.bundle), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
