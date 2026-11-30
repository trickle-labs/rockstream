#!/usr/bin/env python3
"""Validate the immutable GitHub merge-group candidate, never a moving branch tip."""
import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import sys


SHA = re.compile(r"[0-9a-f]{40}")
BASE_REF = "refs/heads/main"
QUEUE_PREFIX = "refs/heads/gh-readonly-queue/main/"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def git(root, *args):
    return subprocess.run(["git", *args], cwd=root, check=True,
                          capture_output=True, timeout=30).stdout


def read_identity(root=None, env=None):
    """Bind payload, Actions context and actual checkout, including on shallow clones."""
    root = Path.cwd() if root is None else root
    env = os.environ if env is None else env
    require(env.get("GITHUB_EVENT_NAME") == "merge_group", "not a merge-group event")
    payload = json.loads(Path(env["GITHUB_EVENT_PATH"]).read_text())
    require(payload["action"] == "checks_requested", "unexpected merge-group action")
    require(payload["repository"]["full_name"] == env["GITHUB_REPOSITORY"],
            "merge-group repository mismatch")
    group = payload["merge_group"]
    base, head = group["base_sha"], group["head_sha"]
    require(all(isinstance(x, str) and SHA.fullmatch(x) for x in (base, head)) and base != head,
            "invalid merge-group commit identity")
    require(group["base_ref"] == BASE_REF, "unsupported merge-group base ref")
    ref = group["head_ref"]
    require(isinstance(ref, str) and ref.startswith(QUEUE_PREFIX) and len(ref) > len(QUEUE_PREFIX)
            and ref == env.get("GITHUB_REF"), "merge-group ref mismatch")
    require(head == env.get("GITHUB_SHA"), "merge-group SHA mismatch")
    require(git(root, "rev-parse", "--verify", "HEAD^{commit}").decode().strip() == head,
            "merge-group checkout mismatch")
    tree = git(root, "rev-parse", "--verify", "HEAD^{tree}").decode().strip()
    require(SHA.fullmatch(tree), "invalid merge-group tree identity")
    return {"base_ref": BASE_REF, "head_ref": ref, "base_sha": base,
            "head_sha": head, "tree_sha": tree}


def describe(root=None, env=None):
    """Return event identity and complete net delta from the event-defined base."""
    root = Path.cwd() if root is None else root
    identity = read_identity(root, env)
    base, head = identity["base_sha"], identity["head_sha"]
    git(root, "merge-base", "--is-ancestor", base, head)
    raw = git(root, "diff", "--no-ext-diff", "--no-textconv", "--name-only",
              "--no-renames", "-z", base, head, "--")
    require(not raw or raw.endswith(b"\0"), "incomplete merge-group diff")
    paths = os.fsdecode(raw[:-1]).split("\0") if raw else []
    require(all(paths) and len(paths) == len(set(paths)), "invalid merge-group paths")
    return identity, sorted(paths)


def validate_admission(needs, root=None, env=None):
    identity = read_identity(root, env)
    classification = needs.get("ci-policy", {})
    outputs = classification.get("outputs", {})
    require(classification.get("result") == "success"
            and outputs.get("scope") == "full" and outputs.get("expensive") == "true"
            and outputs.get("deferred") == "false", "merge-group requires full qualification")
    expected = {"merge_group_base": identity["base_sha"],
                "merge_group_head": identity["head_sha"],
                "merge_group_tree": identity["tree_sha"]}
    require(all(outputs.get(key) == value for key, value in expected.items()),
            "merge-group qualification identity mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("base", "paths"))
    args = parser.parse_args()
    try:
        identity, paths = describe()
        if args.command == "base":
            print(identity["base_sha"])
        else:
            # The existing coupling checker consumes line-oriented file names.
            # Do not split unusual names or silently treat them as another path.
            require(all(path.isprintable() for path in paths), "unsupported merge-group path for coupling check")
            for path in paths:
                print(path)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError) as exc:
        message = str(exc) if type(exc) is ValueError else "invalid or unavailable merge-group evidence"
        print(f"merge-group: {message}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
