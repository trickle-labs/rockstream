#!/usr/bin/env python3
"""Read-only PR/main CI comparison. Tree equality is not qualification reuse."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import re
import subprocess
import tempfile
from datetime import datetime

REPO = "trickle-labs/rockstream"
SHA = re.compile(r"[0-9a-f]{40}")
REQUIRED = {
    "Check", "Check quality", "Select qualification lane", "Version / tag alignment",
    "Formal verify (M1–M4, M6–M7)", "Docker image (release binary)",
    "Nexmark regression gate", "Performance-regression gate (ops/storage/runtime/control)",
    "Verus verify and qualify (VS6) (ubuntu-latest, x86_64-unknown-linux-gnu)",
    "Verus verify and qualify (VS6) (macos-14, aarch64-apple-darwin)",
}


class Inconclusive(ValueError):
    pass


def require(condition, reason):
    if not condition:
        raise Inconclusive(reason)


def timestamp(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(result.tzinfo is not None, "invalid_timestamp")
    return result


def sha(value):
    require(isinstance(value, str) and SHA.fullmatch(value), "invalid_commit_identity")
    return value


def checked_run(run, event, head):
    require(run["repository"]["full_name"] == REPO and run["head_repository"]["full_name"] == REPO
            and run["name"] == "CI" and run["path"] == ".github/workflows/ci.yml"
            and run["event"] == event and run["head_sha"] == head
            and run["status"] == "completed" and type(run["id"]) is int and run["id"] > 0,
            "unexpected_run_identity_or_status")
    require(type(run["run_attempt"]) is int and run["run_attempt"] == 1, "unsupported_run_attempt")


def checked_jobs(run, pages):
    require(isinstance(pages, list) and bool(pages), "missing_job_pages")
    jobs = [job for page in pages for job in page["jobs"]]
    require(all(page["total_count"] == len(jobs) for page in pages)
            and len({j["id"] for j in jobs}) == len(jobs)
            and len({j["name"] for j in jobs}) == len(jobs), "incomplete_or_duplicate_jobs")
    require(all(j["run_id"] == run["id"] and j["run_attempt"] == 1
                and j["head_sha"] == run["head_sha"] and j["workflow_name"] == "CI"
                and j["status"] == "completed" for j in jobs), "mixed_or_unfinished_jobs")
    return jobs


def occupancy(jobs):
    """Use runner-backed timestamps; cancelled placeholder jobs are not execution."""
    completed, cancelled, unknown = 0, 0, []
    for job in jobs:
        outcome = job["conclusion"]
        if outcome == "skipped":
            continue
        try:
            require(type(job.get("runner_id")) is int and job["runner_id"] > 0, "unassigned_runner")
            start, end = timestamp(job["started_at"]), timestamp(job["completed_at"])
            require(end >= start, "reversed_job_time")
            if outcome == "cancelled":
                # GitHub can set started_at on never-started cancelled jobs. Count only
                # the span of real terminal step timestamps contained in the job interval.
                spans = []
                for step in job.get("steps", []):
                    if step.get("status") != "completed" or step.get("conclusion") not in ("success", "failure", "cancelled", "timed_out"):
                        continue
                    try:
                        a, b = timestamp(step["started_at"]), timestamp(step["completed_at"])
                        if start <= a <= b <= end:
                            spans.append((a, b))
                    except (KeyError, TypeError, ValueError, AttributeError):
                        continue
                require(bool(spans), "no_cancelled_step_evidence")
                cancelled += int((max(b for _, b in spans) - min(a for a, _ in spans)).total_seconds())
            else:
                require(outcome in ("success", "failure", "timed_out", "action_required"), "unknown_job_outcome")
                completed += int((end - start).total_seconds())
        except (KeyError, TypeError, ValueError, AttributeError):
            unknown.append(job["id"])
    return {"job_count": len(jobs), "completed_runner_seconds": completed,
            "cancelled_step_span_seconds": cancelled, "unknown_job_ids": sorted(unknown),
            "observed_runner_seconds_lower_bound": completed + cancelled if jobs else None}


def compare(pr, pr_run, main_run, selection, tested, merged, pr_pages, main_pages):
    result = {"schema_version": 1, "mode": "post_merge_audit", "qualification_reuse_authorized": False,
              "status": "inconclusive", "reason": None, "pr": None, "pr_run_id": None,
              "main_run_id": None, "tested_revision": None, "merged_revision": None,
              "tested_tree": None, "merged_tree": None, "base_equal": None,
              "main_conclusion": None, "main_runner_time": None}
    try:
        result.update(pr=pr["number"], pr_run_id=pr_run["id"], main_run_id=main_run["id"])
        require(pr["merged"] is True and pr["base"]["ref"] == "main"
                and pr["base"]["repo"]["full_name"] == REPO
                and pr["head"]["repo"]["full_name"] == REPO, "not_same_repository_main_merge")
        head, merge = sha(pr["head"]["sha"]), sha(pr["merge_commit_sha"])
        checked_run(pr_run, "pull_request", head)
        checked_run(main_run, "push", merge)
        require(pr_run["id"] != main_run["id"] and pr_run["workflow_id"] == main_run["workflow_id"]
                and main_run["head_branch"] == "main", "unexpected_main_workflow")
        require(timestamp(pr_run["created_at"]) <= timestamp(pr_run["updated_at"]) <= timestamp(pr["merged_at"])
                <= timestamp(main_run["created_at"]) <= timestamp(main_run["updated_at"]), "invalid_merge_run_chronology")
        require(pr_run["conclusion"] == "success" and main_run["conclusion"] in ("success", "failure", "cancelled"),
                "no_completed_green_pr_or_main_observation")
        result["main_conclusion"] = main_run["conclusion"]
        result["main_runner_time"] = occupancy(checked_jobs(main_run, main_pages))
        require(selection["scope"] == "full" and selection["expensive"] is True
                and selection.get("deferred", False) is False, "pr_not_full_qualification")
        revision = sha(selection["revision"])
        pr_jobs = checked_jobs(pr_run, pr_pages)
        require(REQUIRED.issubset({j["name"] for j in pr_jobs}) and all(
            j["conclusion"] == ("skipped" if j["name"] == "Version / tag alignment" else "success")
            for j in pr_jobs), "pr_not_complete_full_green")
        require(tested["sha"] == revision and merged["sha"] == merge, "commit_response_mismatch")
        parents = [sha(p["sha"]) for p in tested["parents"]]
        main_parents = [sha(p["sha"]) for p in merged["parents"]]
        require(len(parents) == 2 and parents[1] == head and bool(main_parents), "not_tested_pr_merge_candidate")
        tree, main_tree = sha(tested["tree"]["sha"]), sha(merged["tree"]["sha"])
        require(revision != merge or (tree == main_tree and parents == main_parents), "inconsistent_same_commit")
        status = ("different_tree" if tree != main_tree else
                  "same_commit" if revision == merge else "same_tree_different_commit")
        result.update(status=status, reason="source_comparison_only", tested_revision=revision,
                      merged_revision=merge, tested_tree=tree, merged_tree=main_tree,
                      base_equal=parents[0] == main_parents[0])
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        result["reason"] = str(exc) if isinstance(exc, Inconclusive) else "malformed_or_missing_evidence"
    return result


def gh(*args):
    return subprocess.run(["gh", *args], check=True, capture_output=True, timeout=90).stdout


def api(path, paginated=False):
    args = ("--paginate", "--slurp") if paginated else ()
    return json.loads(gh("api", f"repos/{REPO}/{path}", *args))


def collect(pr_number, pr_run_id, main_run_id, bundle):
    """Collect explicitly identified run pair; do not execute any downloaded files."""
    bundle.mkdir(parents=True, exist_ok=False)

    def save(name, data):
        (bundle / f"{name}.json").write_text(json.dumps(data, indent=2) + "\n")
        return data

    pr = save("pr", api(f"pulls/{pr_number}"))
    pr_run = save("pr-run", api(f"actions/runs/{pr_run_id}"))
    main_run = save("main-run", api(f"actions/runs/{main_run_id}"))
    require(pr["number"] == pr_number and pr_run["id"] == pr_run_id and main_run["id"] == main_run_id,
            "requested_identity_mismatch")
    checked_run(pr_run, "pull_request", sha(pr["head"]["sha"]))
    checked_run(main_run, "push", sha(pr["merge_commit_sha"]))
    for label, run_id in (("pr", pr_run_id), ("main", main_run_id)):
        save(f"{label}-jobs", api(f"actions/runs/{run_id}/attempts/1/jobs?per_page=100", True))
    with tempfile.TemporaryDirectory() as directory:
        gh("run", "download", str(pr_run_id), "--repo", REPO, "--name", "ci-selection", "--dir", directory)
        paths = list(Path(directory).rglob("ci-selection.json"))
        require(len(paths) == 1 and paths[0].is_file() and not paths[0].is_symlink()
                and paths[0].stat().st_size <= 1024 * 1024, "invalid_selection_artifact")
        selection = save("selection", json.loads(paths[0].read_text()))
    save("tested", api(f"git/commits/{sha(selection['revision'])}"))
    save("merged", api(f"git/commits/{sha(pr['merge_commit_sha'])}"))
    # Reruns can start while artifacts are collected. Reject that race rather than mix evidence.
    for run_id, original in ((pr_run_id, pr_run), (main_run_id, main_run)):
        current = api(f"actions/runs/{run_id}")
        require(all(current[k] == original[k] for k in ("id", "run_attempt", "status", "conclusion", "updated_at")),
                "run_changed_during_collection")
    save("collection", {"status": "complete", "pr": pr_number, "pr_run_id": pr_run_id, "main_run_id": main_run_id})


def read_json(path):
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError):
        return None


def audit_bundle(bundle):
    data = [read_json(bundle / f"{name}.json") for name in
            ("pr", "pr-run", "main-run", "selection", "tested", "merged", "pr-jobs", "main-jobs")]
    result = compare(*data)
    marker = read_json(bundle / "collection.json")
    if marker != {"status": "complete", "pr": result["pr"], "pr_run_id": result["pr_run_id"],
                  "main_run_id": result["main_run_id"]}:
        result.update(status="inconclusive", reason="incomplete_collection", tested_revision=None,
                      merged_revision=None, tested_tree=None, merged_tree=None, base_equal=None)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bundle", type=Path, required=True)
    parser.add_argument("--pr", type=int)
    parser.add_argument("--pr-run", type=int)
    parser.add_argument("--main-run", type=int)
    args = parser.parse_args()
    ids = (args.pr, args.pr_run, args.main_run)
    if any(v is not None for v in ids):
        if not all(v is not None and v > 0 for v in ids):
            parser.error("collection requires positive --pr, --pr-run and --main-run IDs")
        if args.bundle.exists():
            parser.error("bundle must not exist before collection")
        try:
            collect(*ids, args.bundle)
        except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
            # Never publish raw downloaded diagnostic output or treat partial collection as complete.
            pass
    print(json.dumps(audit_bundle(args.bundle), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
