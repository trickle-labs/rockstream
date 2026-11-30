#!/usr/bin/env python3
"""Bind full merge-queue qualification to the exact event candidate."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys

REPO = "trickle-labs/rockstream"
SHA = re.compile(r"[0-9a-f]{40}")
QUEUE_PREFIX = "refs/heads/gh-readonly-queue/main/"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def git(*args):
    return subprocess.run(["git", *args], check=True, capture_output=True, timeout=30).stdout


def snapshot(env, *, include_paths=True):
    require(env.get("GITHUB_EVENT_NAME") == "merge_group", "not a merge-group event")
    payload = json.loads(Path(env["GITHUB_EVENT_PATH"]).read_text())
    require(payload["action"] == "checks_requested", "unexpected merge-group action")
    require(payload["repository"]["full_name"] == env["GITHUB_REPOSITORY"] == REPO,
            "unexpected merge-group repository")
    group = payload["merge_group"]
    base, head = group["base_sha"], group["head_sha"]
    require(all(isinstance(v, str) and SHA.fullmatch(v) for v in (base, head)) and base != head,
            "invalid merge-group commit identities")
    ref = group["head_ref"]
    require(group["base_ref"] == "refs/heads/main" and isinstance(ref, str)
            and ref.startswith(QUEUE_PREFIX) and len(ref) > len(QUEUE_PREFIX)
            and ref == env["GITHUB_REF"], "unexpected merge-group refs")
    require(head == env["GITHUB_SHA"] == git("rev-parse", "HEAD").decode().strip(),
            "merge-group checkout revision mismatch")
    tree = git("rev-parse", "HEAD^{tree}").decode().strip()
    require(SHA.fullmatch(tree), "invalid candidate tree")
    identity = {"base_sha": base, "head_sha": head, "tree_sha": tree,
                "base_ref": group["base_ref"], "head_ref": ref}
    result = {"identity": identity, "token": f"{base}:{head}:{tree}"}
    if include_paths:
        # Only the selector and coupling gate need complete ancestry. The
        # final aggregates can validate identity on their shallow checkout.
        git("merge-base", "--is-ancestor", base, head)
        raw = git("diff", "--no-ext-diff", "--no-textconv", "--no-renames",
                  "--name-only", "-z", base, head, "--")
        require(not raw or raw.endswith(b"\0"), "incomplete merge-group diff")
        paths = raw[:-1].decode("utf-8").split("\0") if raw else []
        # The existing coupling checker is line-oriented. Reject ambiguous
        # filenames instead of silently losing a coordination path.
        require(all(p and all(ord(c) >= 32 and ord(c) != 127 for c in p) for p in paths)
                and len(paths) == len(set(paths)), "unsupported merge-group diff path")
        result["paths"] = sorted(paths)
    return result


def check_admission(env, needs):
    current = snapshot(env, include_paths=False)
    selector = needs["ci-policy"]
    outputs = selector["outputs"]
    require(selector["result"] == "success" and outputs.get("scope") == "full"
            and outputs.get("expensive") == "true" and outputs.get("deferred") == "false",
            "merge group requires successful full qualification selection")
    require(outputs.get("merge_group_identity") == current["token"],
            "merge-group selection identity mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("snapshot", "coupling", "check"))
    args = parser.parse_args()
    try:
        if args.command == "check":
            check_admission(os.environ, json.loads(os.environ["CI_NEEDS"]))
        else:
            result = snapshot(os.environ)
            if args.command == "snapshot":
                print(json.dumps(result, ensure_ascii=True))
            else:
                identity = result["identity"]
                print(f"{identity['base_sha']}..{identity['head_sha']}")
                for path in result["paths"]:
                    print(path)
    except (OSError, KeyError, TypeError, ValueError, AttributeError, subprocess.SubprocessError):
        print("Merge-group identity, ancestry, diff or full-scope admission could not be validated", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
