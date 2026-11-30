# CI test target and mandatory-case accounting (#110)

This page defines the test safety-gate contract. The source of truth for assignment is [`scripts/ci-test-matrix.json`](../scripts/ci-test-matrix.json), validated against **live Cargo metadata**, not a checked-in target count.

## Fast feedback and measurement (#458)

The CI selection job runs the shared `make pr-preflight` implementation
(formatting for full scope, documentation admission and its self-test for both
scopes) before the expensive jobs become runnable. A failed preflight makes
the selection job fail; the final `Check` must still reject the failed
selection and missing qualification. No successful candidate's test inventory
or qualification policy changes. The other quality checks remain required.
The accounting runner writes a bounded failure summary with target/case IDs
and the reproduction command; exact captured reasons remain in the accounting
artifact rather than being duplicated in a public summary.

Measure one explicit Actions attempt without scheduling another runner:

```sh
set -o pipefail
gh api "repos/trickle-labs/rockstream/actions/runs/$RUN_ID/attempts/$ATTEMPT/jobs?per_page=100" --paginate --slurp | python3 scripts/ci-run-metrics.py
```

The report rejects partial/duplicate pagination and mixed attempts. Job queue
time is creation-to-start (including scheduling delays); execution time is
start-to-completion. Sums are across jobs, not workflow wall time or billed
minutes. Skipped, cancelled and unfinished jobs are counted but excluded from
timing aggregates, so these are observed occupied seconds, not total resource
consumption for aborted runs. Missing or invalid timestamps are explicitly
reported, never treated as zero. Compare representative completed attempts and
track trigger-to-green separately using run metadata.

## Assignment and execution

`python3 scripts/ci-test-inventory.py check --out target/ci-test-results/assignment.json` discovers workspace packages and testable Cargo lib, binary, and integration targets, checks ownership, verifies feature and service requirements, and rejects unowned or stale simulation targets. Simulation integration targets have **explicit names**; other workspace test targets use package ownership. An added simulation target without an explicit group fails the PR gate. All testable targets of a newly introduced workspace package require an assignment. Non-test Cargo artifacts (examples, benchmarks, build scripts, the fuzz harness) are outside this libtest inventory.

`python3 scripts/ci-test-inventory.test.py` exercises negative controls for missing assignment, missing feature/service, empty mandatory selection, ignored mandatory case, missing terminal event, and unexpected in-test skip.

`python3 scripts/ci-policy.test.py` checks lane selection, the actual `Check` dependency expression (including failure, cancellation, missing results and unexpected skips), expensive-step guards, and unavailable/wrong-revision/wrong-ID image rejection.

`python3 scripts/ci-test-inventory.py run --job <job>` compiles selected Cargo test harnesses with declared features, executes them with machine-readable libtest output, compares `--list` IDs with terminal execution events, and writes `target/ci-test-results/<job>.json`. Every record contains the exact `package::kind/target::case` ID, outcome, job/tier, active package features, declared services, and a reason for any limitation or selection omission. A binary compiling or listing its tests is **not** a passing execution. A harness exit failure or missing terminal event is fatal. A test which prints a `SKIP` marker while returning success is not credited. A missing Docker daemon or configured image is a failed prerequisite, never success.

A known `#[ignore]` case may only be recorded as a **limitation** if individually identified with a meaningful reason under `known_limitations`. These do **not** count as passes or prove the claimed behavior. Unknown ignored cases fail. The R1 real-worker gateway-to-worker source-transport proof and the three empty MinIO placeholders in `lfs_catalog.rs` are currently limitations. They must be implemented and removed from the limitation ledger before they can be claimed as passing mandatory proofs. The ordinary mandatory tests in their targets remain required.

## Ownership and expensive jobs

| Job key | Trigger | Scope |
| --- | --- | --- |
| `pr-workspace` | CI PR/push | Default testable Cargo targets in lightweight workspace packages, excluding oracle |
| `pr-crates` | CI PR/push | Connectors, control and runtime, with per-package features |
| `pr-oracle` | CI PR/push | All oracle tests, including broad properties and retraction seeds |
| `pr-ops` | CI PR/push | Operator tests, including storage/cache boundaries |
| `pr-storage-sql` | CI PR/push | Storage and SQL, with SQL TestContainers enabled |
| `pr-gateway` | CI PR/push | Eight conformance-producing targets and their documentation consumer; requires Docker |
| `pr-gateway-components` | CI PR/push | Remaining gateway targets with TestContainers; all-family 10,000-row proportionality checks |
| `pr-postgres-differential` | CI PR/push | Default-feature PostgreSQL differential target, including the ignored reference corpus, requires Docker |
| `pr-sim-unit` | CI PR/push | Simulation library |
| `pr-sim` | CI PR/push | Explicitly assigned ordinary simulation integration targets |
| `pr-ha` | CI PR/push | Separate HA suite; Docker hard prerequisite |
| `nightly-seeds` | daily schedule, dispatch, tags | 100,000-seed chaos, SQL fuzz seed harness, longer simulation soaks, and all-family million-row gateway proportionality checks |
| `nightly-docker` | daily schedule, dispatch | Docker simulation/MinIO/recovery and resource tests |
| `release-docker` | tag or explicit dispatch | Real rolling-upgrade cases; requires two configured distinct image references |
| `daily-resource` | separate daily resource-soak workflow | Four-hour MinIO resource-lifecycle gate, independently reported (the existing dedicated workflow owns it) |

The PR jobs are called in `ci.yml`, also on its weekly schedule and explicit dispatch. Seeded, Docker and release suites are called in `test-accounting-expensive.yml`; the existing specialized resource, real-cluster chaos, and fuzz workflows remain independent reports. Release image variables `ROCKSTREAM_ROLLING_N_IMAGE` and `ROCKSTREAM_ROLLING_N_PLUS_1_IMAGE` must reference distinct, available images. If absent, the release job fails and the release claim remains blocked. The specialized real-cluster chaos job retains its per-cell SLO gate; no retry or non-blocking bypass is added.

**Mandatory PR safety checks, collectively:** `Check` (quality + nine test shards + default-feature PostgreSQL differential accounting + ordinary CLI consumers on both platforms + lane selection), `Control-plane HA smoke`, `Formal verify (M1–M4, M6–M7)`, both `Verus verify and qualify (VS6)` platform checks, `Nexmark regression gate`, `Performance-regression gate (ops/storage/runtime/control)`, and `Docker image (release binary)`. The performance gate aggregates four independently scheduled package suites. The `Check` aggregator depends on these jobs and fails if any mandatory dependency is failed, skipped, cancelled, or missing. **Do not use an older green `Check` run as evidence that independently scheduled checks have passed.** Check the individual job conclusions and recorded lane selection for the PR commit. Existing main ruleset check names remain unchanged; workflow, composite-action and CI policy changes require maintainer ownership review.

## Consolidated PR execution (#199)

The gateway feature matrix is intentional: `pr-gateway` runs all owned targets once with `testcontainers` (the package's only declared feature, equivalent to the previous `--all-features` conformance pass). `pr-postgres-differential` exclusively owns `pg18_differential_conformance_tests` with default features, including `--include-ignored`. Thus default-feature reference coverage remains, while that target no longer also runs in the TestContainers pass. The eight `conformance_targets` emit raw libtest events to `target/pgwire-test-results.json` from their accounted invocation. `conformance_doc_tests` runs last and consumes the freshly cleared and regenerated report. Both raw conformance events and exact accounting JSON are uploaded even on failure; missing artifacts fail visibly. No case assertion or ignored-case waiver is weakened.

`Docker image (release binary)` builds and smoke-tests one production image per CI run, tagged and labelled with the candidate `GITHUB_SHA`. It uploads an immutable run-local artifact and exposes its Docker image ID. The HA consumer downloads that artifact, requires Docker, verifies both image ID and revision label, then creates the test harness's required `rockstream-tc-test:latest` alias. It records the verified revision and ID in `candidate-image.tsv`. Missing images, unavailable artifacts, or identity mismatches fail before HA tests. Gateway starts independently after lane selection: its servers run in process and its MinIO, PostgreSQL, Kafka and driver containers use their own images. Docker remains mandatory for gateway. Adding a production-image consumer there requires restoring the image prerequisite and identity verification. Separate release rolling-upgrade evidence still requires its two distinct configured image references.

Only `canonical_type_tests` and `arrangement_spec_isolation_tests` use four libtest threads. These targets operate on local in-memory values with no services, environment mutation, shared ports or files; their exact terminal case identities, outcomes and captured output matched one serial execution and five four-thread repetitions locally. All other targets, including gateway, HA, global-state tests and Docker tests, remain serial within a job. Balanced package/target owners run on separate runners, so process globals, files, Docker daemons and port spaces are isolated. Conformance producers and their documentation consumer retain one owner and serial report ordering. New parallel targets require explicit ownership and a bounded thread count in the existing matrix. Reports record thread counts, target execution seconds and package build seconds (the latter is repeated per target, so count it only once per package).

The four `view_refresh_proportionality_tests` cases retain their exact IDs and
million-row workload under `nightly-seeds`. Four new PR cases call the same shared
functions with 10,000 rows and ten commits. All project, aggregate, join and session
families retain the same delta-work assertions; a full-table rescan exceeds the
unchanged threshold at either scale. Only failures specific to the million-row
scale are deferred to the daily/tag lane. That lane compiles this gateway target
with default features and records it through the existing inventory runner.

Each benchmark package keeps its existing baseline, comparison command and maximum
of two comparator retries, but gets its own runner. Build failures fail immediately
and cannot be hidden by `tee`. The named performance check requires every matrix
cell to succeed for full CI; only an explicitly classified prose lane permits the
whole matrix to be skipped. The separate CLI-only release builds remain mandatory
on Linux and macOS alongside clean Verus qualification: workspace and CLI-only
feature resolution are not identical. Clean workspace binaries are also smoke-tested.

Clean Verus qualification runs debug/verification and release phases on separate
runners for each platform. Each phase uses a fresh target directory and the same
commands and time budgets as the serial runner (`VERUS_QUALIFICATION_PHASE=all`,
still the local default). A phase emits `phase.json`, never `qualification.json`.
The existing named Verus checks require all four phase jobs, then validate and merge
the matching platform artifacts. Revision, target, input digests, exact step IDs,
success statuses, budgets and runtime binary hashes must match before a full
qualification record is written. Downloaded binaries regain executable mode only
after digest verification. Missing or mismatched evidence fails the required check.

Libtest runs with `--report-time`; terminal events that supply `exec_time` also
record per-case `execution_seconds` in the same accounting report. Missing or
ignored cases do not acquire fabricated timings. Timing does not change outcome
classification, report ordering, or mandatory execution requirements. Case time
includes its fixture setup and teardown; it is not a separate service-start metric.
See the [October critical-path investigation](ci-critical-path-2026-10.md) for
measured baseline costs, coverage analysis, and explicitly estimated savings.

## Qualification lanes

| Lane | Benchmarks and both Verus platforms | Correctness and release evidence |
| --- | --- | --- |
| PR, documentation only | Explicit exclusion recorded in `ci-selection.json`; required check jobs succeed with an exclusion message | All ordinary correctness, accounting and image checks remain mandatory |
| PR, code/proof/dependency/performance/CI or unknown paths | Full benchmark gates and both platform qualification matrices before merge | Existing deterministic correctness/regression tests remain mandatory |
| Targeted/on-demand | Dispatch `CI` on the candidate branch/ref to request full qualification | Does not substitute for a different revision's required PR checks |
| Nightly | `CI` runs full benchmark and Verus qualification on the scheduled main revision | Existing seeded/Docker/soak workflows retain revision-bound failures and reproducible seed/input reporting |
| Release tag | Full benchmark and Verus qualification | Separately required rolling-upgrade, soak and release sign-off artifacts remain required |

Only PRs exclusively changing `README.md`, `CHANGELOG.md`, or Markdown files under `docs/` qualify for the documentation exclusion. Empty diffs, renames out of code (both old/new paths are inspected), unknown paths, diff errors, and missing/invalid policy outputs cannot exclude mandatory work. Main pushes, tags, nightly and manual runs always request full qualification. A successful exclusion check is selection evidence, not proof that qualification executed. The active main ruleset does not need a remote mutation: required check names stay stable, and `Check` still rejects skipped mandatory jobs. Bugs discovered by nightly or qualification runs should carry their revision and reproducible seed/input into deterministic PR regression tests where feasible.

## Cost evidence

The successful [baseline run 39044539905](https://github.com/trickle-labs/rockstream/actions/runs/39044539905) used revision `bbd608f0174b82cf53dfc6edb80df966154e1cb1` (the issue's source baseline is `2db59e45`). Its job timestamps total **462.75 runner-minutes**, with **159.65 minutes** from workflow creation to completion and **324.25 summed job queue-minutes** (job creation to start, including scheduling delays; this is not wall-clock queue time or billable usage). Gateway took **105.60 minutes**: image build **20.30**, the redundant conformance pass **26.25**, and accounting build/execution **56.65**. Its accounting artifact records 979 passing case IDs across 133 targets, including 11 differential cases transferred to exclusive default-feature ownership here. HA and release-image jobs separately spent 19.93 and 20.48 minutes building the same Dockerfile.

These are measured baseline costs, not measured savings. Image transfer, cache state and the new image dependency can affect latency. The PR's hosted run must supply the candidate measurement before claiming end-to-end savings: compare job creation/start/completion timestamps, Cargo `Finished` compilation timings in logs, per-target execution timings, and the union of exact case IDs/outcomes in gateway and differential accounting artifacts. The union must retain all baseline IDs; feature changes are the intentional differential ownership change above. Preserve run URLs and account for added/removed tests if main advances. Raw baseline libtest output did not separate target execution time, so do not infer that split from aggregate accounting duration. No GitHub rate-limit improvement is claimed.

Coverage runs daily; Simulation Soak and Scheduled Fuzz Soak run every six
hours, plus manual dispatch. These three no longer run on main pushes; their
scheduled snapshots cannot prove every merged commit individually. The
fuzz-runner self-test (from #196) continues on PRs, but full fuzz engine soaks
remain scheduled/manual. PR HA executes once through the existing `pr-ha`
case-accounting runner, preserving the per-case transcript and debug setting.

### Explicit prose-only CI scope (partial CI-cost optimization)

Changes limited to `AGENTS.md`, an `openwiki/` directory, or `.openwikiignore`
at any depth do not trigger branch-push or pull-request CI workflows. Mixed
changes still run the workflows matching their other paths. Scheduled, manual,
and release-tag runs retain their existing triggers; GitHub does not apply
path filters to tag pushes.

Main currently requires checks from `CI`. GitHub leaves required checks pending
when path filters skip the workflow, so metadata-only PRs will be blocked from
merging under the current ruleset. These filters do not change repository
rules or produce qualification evidence.

`ci-policy` now shares the conservative path allowlist in `scripts/ci-scope.py`.
Only a pull request whose **every** changed file is allowlisted prose can use
lightweight CI: `AGENTS.md`, `CODE_OF_CONDUCT.md`, `CONTRIBUTING.md`,
`ROADMAP.md`, `NEW_ROADMAP.md`, `.github/copilot-instructions.md`, or
Markdown files under `.github/prompts/`, `.github/skills/`,
`docs/agents/`, `docs/implementation-plans/`, and `sign-offs/`.
Empty/unknown/mixed changes, ordinary documentation with executable examples,
all source, checker and CI file edits, and non-PR events select full CI.

For prose only, `Check quality` still runs documentation, policy, link,
sign-off, admission and checker self-tests; Rust compilation, Cargo inventory,
gateway/HA/Docker/Postgres, and mandatory execution suites are excluded.
The two required Verus platform jobs and the Nexmark/performance jobs report
explicit exclusion rather than a fabricated verification result. The `Check`
aggregator reads the complete dependency results and the selected lane:
only the named prose exclusions may be skipped; a failed, cancelled, missing,
or unexpectedly skipped job always fails. `CI scope: prose` reports
**no execution or release qualification evidence** for excluded jobs.
The original `ci-policy` candidate revision artifact and fail-closed
source classification remain in place.

Reproduce the negative gates with
`python3 -B scripts/ci-scope.test.py` and
`python3 scripts/ci-policy.test.py`. This does not relax branch protection
or the frozen release-process qualification required for #132.

**Separate scheduled/release safety reports:** `Test Accounting — Expensive Suites` (`Nightly seeded simulation accounting`, `Nightly Docker test accounting`, `Release rolling-upgrade test accounting`); `Simulation Soak`; `Long-Duration Resource Soak`; `Real Cluster Chaos Soak`; `Coverage`; `Scheduled Fuzz Soak`. These may not run on every PR and are **not implied** by green PR checks. Their own red conclusions block any safety or release claim requiring them; record their run URLs and evidence artifacts explicitly in release sign-off. The issue does not authorize claiming formal, HA, or release proof from absent/skipped jobs.

## Boundaries

The libtest accounting report proves that tests were selected and reported results, **not** that a test's assertions faithfully exercise production behavior (see [test-suite audit](test-suite-audit-2026-09-21.md)). Benchmarks, doctests, cargo-fuzz engine execution, FizzBee, Verus, and long-lived soak reports are tracked by their separate existing tools; they cannot be inferred from this test-case manifest. A test that silently early-returns without printing a skip cannot be proven to execute its claimed scenario by libtest alone: such tests need explicit scenario assertions and fail-closed prerequisites. CI sets `ROCKSTREAM_REQUIRE_DOCKER=1` on Docker-owned test suites and preflights the daemon.

## Advisory impact analysis (#458)

Full-scope PR CI now records a `ci-impact-shadow` artifact from the existing
quality job. This is **shadow-only**: no workflow or required check reads this
report to decide whether to run, pass, or merge. Existing full/prose selection,
test ownership, feature and service requirements, formal proofs, clean
cross-platform qualification, benchmarks, Docker, HA and release requirements
remain unchanged. Independent workflows are outside this model and unchanged.

The classifier (`scripts/ci-impact-shadow.py`) checks the exact candidate
checkout and base ancestry, obtains a NUL-delimited complete Git diff without
rename inference, and reads live workspace Cargo metadata without resolving or
downloading dependencies. The model includes all declared local dependency
edges, including optional, target-specific, build, development and renamed
dependencies. Reverse transitive closure includes cycles. The existing
inventory's actual target assignment and job selection determine impacted
accounted PR jobs, including explicit target owners and supplemental selections.
If any target's package is affected, the entire owner job is selected.

The initial model accepts only added or modified regular Rust files beneath
`src/`, `tests/` or `benches/` in known product crates. A deletion (including
the old side of a rename), manifest, lockfile, build script, fixture, contract,
proof outside those crate paths, vendored code, ordinary documentation,
workflow or unknown input yields full fallback. A dirty or mismatched
checkout, incomplete diff, unsupported metadata, unresolved local dependency,
invalid inventory or timeout also produces no omission proposal.

Interpret the revision-bound JSON report as follows:

- `all_accounted_pr_jobs`: the existing accounting job universe; all actual
  admission conditions remain unchanged.
- `graph_selected_pr_jobs`: jobs with at least one target in the changed
  package or its reverse dependency closure.
- `graph_unaffected_pr_jobs`: jobs not reached by the declared Cargo graph,
  **not** proof of independence.
- `review_candidate_pr_jobs` and `review_candidate_target_ids`: the smaller
  investigation-only set drawn from workspace, crates and ops shards.
  Gateway, PostgreSQL differential, simulation, HA, oracle, storage/SQL and
  non-accounting qualification remain held regardless of the graph. Storage/SQL
  has a separate post-ack ENOSPC evidence step outside target accounting.
- `hypothetical_retained_pr_jobs`: the accounting jobs remaining after this
  hypothetical selection, not the jobs actually executed.
- `full_fallback` (or no report): no proposed omission. The report has no
  authority to approve a candidate.

Reproduce on a clean checkout of the exact candidate, with its actual base
as an ancestor (do not substitute an unrelated branch tip):

```sh
python3 -B scripts/ci-impact-shadow.py --base "$BASE_SHA" --revision "$CANDIDATE_SHA"
python3 -B scripts/ci-impact-shadow.test.py
```

Before proposing any narrower admission policy, gather shadow artifacts from
representative ready code PRs that still execute the existing full CI. Join
reports to the same candidate revision's accounting artifacts and complete job
outcomes/timing report. Compare the exact candidate target identities and actual
test execution evidence, and count failures in would-be deferred jobs as
counterexamples to the proposal. Missing, cancelled, incomplete, or
revision-mismatched artifacts are inconclusive. A green sample is not proof
that the dependency model is complete; cross-crate includes, spawned binaries,
generated inputs, feature interaction and non-Cargo safety/contract edges need
separate analysis and negative controls before any omission is enabled.
Measure candidate job execution minutes separately from workflow wall time;
shadow reports alone do not establish latency savings. Review any future policy
change with the maintainers and keep the existing fail-closed gate until then.
 
### Compare shadow predictions to completed CI evidence

The shadow report schema v2 records the PR head, actual tested candidate revision,
repository, Actions run and attempt, raw test-policy digest, and the complete
expected target/feature/service inventory for every accounted PR job. Execution
accounting records the same run identity and policy digest. These are evidence
joins, not new qualification gates.

On a maintainer checkout with authenticated read access through GitHub CLI, collect
one **completed primary PR CI run, first attempt only** into a new local directory:

```sh
python3 -B scripts/ci-impact-compare.py --run-id "$RUN_ID" --bundle "target/impact-$RUN_ID"
```

Reproduce the comparison from the saved JSON, without network access:

```sh
python3 -B scripts/ci-impact-compare.py --bundle "target/impact-$RUN_ID"
python3 -B scripts/ci-impact-compare.test.py
```

The collector reads the run, all pages of attempt-specific job metadata, lane
selection, shadow report and all eleven accounting artifacts. It neither starts
a workflow nor changes remote state. Do not commit the raw evidence bundle: test
accounting artifacts can contain captured diagnostic text. The comparison prints
case IDs and counts, not captured test errors or logs. The initial implementation
rejects reruns, including partial reruns, rather than mixing artifacts reused
across attempts. Older reports lacking provenance and expired/missing evidence
are inconclusive; keep the first-attempt bundle while artifacts are available.

The JSON verdict is advisory:

- `observed_green`: complete full-scope green CI with matching run, revision,
  policy, target identities, features, services, unique case IDs and terminal
  accounting totals. Known limitations are checked against the recorded policy
  and counted separately from executed passes. This verifies consistency of
  evidence, not an independent proof that libtest discovery or the test
  assertions cover every possible dependency.
- `counterexample`: a would-be deferred job actually failed and its accounting
  evidence matches the selected run and expected targets. A job-level failure
  can reflect infrastructure or reporting rather than a product regression;
  inspect the recorded failed case IDs and distinguish these when triaging.
  A valid counterexample remains visible even if another artifact is absent.
- `inconclusive`: missing, stale, malformed, cancelled, unexpected or incomplete
  evidence, unsupported run/attempt, or full CI not green. A failed job with
  missing accounting is visible in the job status but is not a confirmed case
  counterexample. No potential savings total is credited.
- `no_proposal`: a conservative fallback or a complete observation with no
  candidate jobs.

Only a complete full green observation yields comparable whole-run execution
seconds and hypothetical candidate-job seconds/fraction. These are observed
occupied runner seconds, **not** queue time, billing, predicted wall-clock
speedup, or proof that omitting the jobs is safe. Divide seconds by 60 for
runner-minutes. The comparator is deliberately an operator-side, read-only
tool: CI only runs its self-tests, with no new runner job or permissions.
No workflow reads this verdict or uses it to authorize omissions.
