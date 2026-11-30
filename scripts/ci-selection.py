#!/usr/bin/env python3
"""Select CI scope and record whether a draft PR defers qualification."""
import json
import os
from pathlib import Path
import subprocess
import importlib.util
import runpy

_SCOPE = Path(__file__).with_name("ci-scope.py")
_SPEC = importlib.util.spec_from_file_location("ci_scope", _SCOPE)
_SCOPE_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_SCOPE_MODULE)


def selection(paths: list[str], event: str) -> dict:
    # One conservative allowlist is shared with the required-check gate.
    scope = _SCOPE_MODULE.scope_for_paths(paths) if event == "pull_request" else "full"
    excluded = scope == "prose"
    return {
        "expensive": not excluded,
        "scope": scope,
        "reason": "prose-only PR" if excluded else "full qualification required",
        "paths": paths,
    }

def main() -> None:
    event = os.environ["GITHUB_EVENT_NAME"]
    paths = []
    deferred = False
    group = None
    if event == "merge_group":
        helper = runpy.run_path(str(Path(__file__).with_name("ci-merge-group.py")))
        group, paths = helper["describe"]()
    elif event == "pull_request":
        payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
        pr = payload["pull_request"]
        deferred = pr.get("draft")
        if type(deferred) is not bool:
            raise ValueError("missing or invalid pull request draft state")
        base = pr["base"]["sha"]
        proc = subprocess.run(
            ["git", "diff", "--name-only", "--no-renames", "-z", base, os.environ["GITHUB_SHA"]],
            check=True, capture_output=True, text=True,
        )
        paths = [path for path in proc.stdout.split("\0") if path]
    result = {"revision": os.environ["GITHUB_SHA"], **selection(paths, event),
              "deferred": deferred}
    if group is not None:
        result["merge_group"] = group
    Path("target").mkdir(exist_ok=True)
    Path("target/ci-selection.json").write_text(json.dumps(result, indent=2) + "\n")
    with open(os.environ["GITHUB_OUTPUT"], "a") as output:
        output.write(f"expensive={str(result['expensive']).lower()}\n")
        output.write(f"scope={result['scope']}\n")
        output.write(f"deferred={str(deferred).lower()}\n")
        if group is not None:
            output.write(f"merge_group_base={group['base_sha']}\n")
            output.write(f"merge_group_head={group['head_sha']}\n")
            output.write(f"merge_group_tree={group['tree_sha']}\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
