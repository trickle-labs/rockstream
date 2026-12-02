#!/usr/bin/env bash
# check-path-coupling.sh — DC.2 path-coupling gate (v0.22).
#
# Any change to a coordination protocol in a coordination crate or DESIGN.md
# must be accompanied by a corresponding touch to formal/*.fizz or
# FIZZBEE_TEST_PLAN.md in the same commit/PR.
#
# Called by CI on every push and PR. Also callable locally.
#
# Usage:
#   ./scripts/check-path-coupling.sh            # uses HEAD~1..HEAD
#   BASE=main ./scripts/check-path-coupling.sh  # compares feature branch to main
set -euo pipefail

ROOT="$(git rev-parse --show-toplevel)"

# Determine the diff range. A queue candidate can contain multiple PRs.
# Its immutable event base, not HEAD~1 or a moving branch tip, is authoritative.
if [ "${GITHUB_EVENT_NAME:-}" = merge_group ]; then
    SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
    group_diff=$(python3 "$SCRIPT_DIR/ci-merge-group.py" coupling)
    RANGE="${group_diff%%$'\n'*}"
    raw_changed_files=""
    if [[ "$group_diff" == *$'\n'* ]]; then
        raw_changed_files="${group_diff#*$'\n'}"
    fi
else
    if [ -n "${GITHUB_BASE_REF:-}" ]; then
        # Running in a GitHub Actions PR — compare PR head against the base branch.
        BASE_SHA=$(git merge-base "origin/${GITHUB_BASE_REF}" HEAD)
        RANGE="${BASE_SHA}..HEAD"
    elif [ -n "${BASE:-}" ]; then
        RANGE="${BASE}..HEAD"
    else
        RANGE="HEAD~1..HEAD"
    fi
    # A Git failure must not become an empty, passing path filter.
    raw_changed_files=$(git diff --no-ext-diff --no-textconv --no-renames --name-only "$RANGE" --)
fi

# Benchmark baselines record measurements, not protocol changes.
changed_files=$(printf '%s\n' "$raw_changed_files" \
    | grep -v '^formal/verus/' \
    | grep -v '/benches/baseline/' || true)

# Blank-line-only edits do not change protocol semantics. Git's --quiet
# and --exit-code report raw differences even when --ignore-blank-lines
# suppresses the patch. Inspect the filtered patch and check Git's status
# separately, retaining additions, deletions, mode changes and binary diffs.
substantive_files=""
while IFS= read -r file; do
    [ -n "$file" ] || continue
    if patch=$(git --literal-pathspecs diff --patch --no-color --no-renames --no-ext-diff --no-textconv --ignore-blank-lines "$RANGE" -- "$file"); then
        [ -n "$patch" ] || continue
    else
        status=$?
        echo "check-path-coupling: could not inspect changed path" >&2
        exit "$status"
    fi
    substantive_files+="${file}"$'\n'
done < <(printf '%s\n' "$changed_files")
changed_files="${substantive_files%$'\n'}"

if [ -z "$changed_files" ]; then
    echo "check-path-coupling: no changed files found for range '$RANGE' — skipping."
    exit 0
fi

# Benchmark baselines calibrate measurements; they do not change coordination.
changed_files=$(echo "$changed_files" | grep -Ev '^crates/rockstream-runtime/benches/baseline/' || true)

if [ -z "$changed_files" ]; then
    echo "check-path-coupling: only benchmark baselines changed — OK."
    exit 0
fi

# Coordination implementation sources and design doc — changes here require a model touch.
# Data-plane behavior covered by focused checks does not need a FizzBee model.
# Durable catalog reconstruction is specified in FIZZBEE_TEST_PLAN.md §3.6 and
# checked by exact catalog recovery tests.
changed_files=$(echo "$changed_files" | grep -Ev '(^|/)(tests|benches)/|^crates/rockstream-storage/src/reader\.rs$|^crates/rockstream-storage/src/catalog/' || true)

if [ -z "$changed_files" ]; then
    echo "check-path-coupling: only data-plane tests/benchmarks changed — OK."
    exit 0
fi

# Inline unit tests can live in coordination source files. Exclude only diffs
# contained in a trailing #[cfg(test)] mod tests block on both sides.
RANGE_BASE="${RANGE%%..*}"
RANGE_HEAD="${RANGE##*..}"

test_module_line() {
    local revision="$1"
    local file="$2"
    git show "$revision:$file" 2>/dev/null | awk '
        /^[[:space:]]*#\[cfg\(test\)\][[:space:]]*$/ {
            cfg_line = NR
            next
        }
        cfg_line && /^[[:space:]]*$/ { next }
        cfg_line && /^[[:space:]]*mod[[:space:]]+tests[[:space:]]*\{/ {
            test_line = cfg_line
            cfg_line = 0
            next
        }
        cfg_line { cfg_line = 0 }
        test_line && NR > test_line && /^[^[:space:]]/ &&
            $0 !~ /^}$/ && $0 !~ /^\/\// && $0 !~ /^\/\*/ && $0 !~ /^\*/ {
            trailing_code = 1
        }
        END { if (test_line && !trailing_code) print test_line }
    '
}

rust_test_only_change() {
    local file="$1"
    local base_line head_line hunks header old_start new_start
    [[ "$file" == *.rs ]] || return 1
    base_line=$(test_module_line "$RANGE_BASE" "$file")
    head_line=$(test_module_line "$RANGE_HEAD" "$file")
    [[ -n "$base_line" && -n "$head_line" ]] || return 1
    hunks=$(git --literal-pathspecs diff --no-renames --no-ext-diff --no-textconv --unified=0 "$RANGE" -- "$file" | grep '^@@' || true)
    [[ -n "$hunks" ]] || return 1

    while IFS= read -r header; do
        [[ "$header" =~ ^@@[[:space:]]-([0-9]+)(,[0-9]+)?[[:space:]]\+([0-9]+)(,[0-9]+)?[[:space:]]@@ ]] || return 1
        old_start=${BASH_REMATCH[1]}
        new_start=${BASH_REMATCH[3]}
        [ "$old_start" -gt "$base_line" ] || return 1
        [ "$new_start" -gt "$head_line" ] || return 1
    done < <(printf '%s\n' "$hunks")
}

inline_test_files=""
other_files=""
while IFS= read -r file; do
    [ -n "$file" ] || continue
    if rust_test_only_change "$file"; then
        inline_test_files+="${file}"$'\n'
    else
        other_files+="${file}"$'\n'
    fi
done < <(printf '%s\n' "$changed_files")
changed_files="${other_files%$'\n'}"
if [ -z "$changed_files" ] && [ -n "$inline_test_files" ]; then
    echo "check-path-coupling: only inline unit tests changed — OK."
    exit 0
fi

COORDINATION_PATTERNS=(
    "crates/rockstream-runtime/src/"
    "crates/rockstream-control/src/"
    "crates/rockstream-connectors/src/"
    "crates/rockstream-storage/src/"
    "DESIGN.md"
)

# Model files — at least one must be touched if coordination files changed.
MODEL_PATTERNS=(
    "formal/"
    "FIZZBEE_TEST_PLAN.md"
)

coordination_changed=0
for pattern in "${COORDINATION_PATTERNS[@]}"; do
    if echo "$changed_files" | grep -q "^${pattern}"; then
        coordination_changed=1
        break
    fi
done

if [ "$coordination_changed" -eq 0 ]; then
    echo "check-path-coupling: no coordination source or DESIGN.md changes — OK."
    exit 0
fi

# Coordination files changed — verify that a model file was also touched.
model_touched=0
for pattern in "${MODEL_PATTERNS[@]}"; do
    if echo "$changed_files" | grep -q "^${pattern}"; then
        model_touched=1
        break
    fi
done

if [ "$model_touched" -eq 0 ]; then
    echo ""
    echo "PATH-COUPLING VIOLATION: coordination source or DESIGN.md changed without a"
    echo "corresponding touch to formal/*.fizz or FIZZBEE_TEST_PLAN.md."
    echo ""
    echo "Changed coordination files:"
    echo "$changed_files" | grep -E "^(crates/rockstream-(runtime|control|connectors|storage)/src/|DESIGN\.md)" || true
    echo ""
    echo "Fix: update the relevant FizzBee model and/or FIZZBEE_TEST_PLAN.md §3.6"
    echo "to reflect the protocol change before merging."
    echo ""
    echo "See FIZZBEE_TEST_PLAN.md §4.4 DC.2 for the full policy."
    exit 1
fi

echo "check-path-coupling: coordination change accompanied by model touch — OK."
