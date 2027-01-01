# Redis coverage review

[简体中文](coverage-review.zh_CN.md)

## Current status and historical measurements

Latest recorded implementation measurement: 2026-11-11; functions 664/696 (95.40%), lines 6,587/6,827 (96.48%), regions 10,464/10,941 (95.64%). The full configured `ci-check.sh` and standalone coverage run exited 0, passing the configured coverage gates. See the [current implementation evidence](implementation-evidence-73af5c86.md) and [archived reports and tested-input seal](../.infra/coverage/evidence-73af5c86/tested-inputs.json). The coverage capture measured a dirty worktree based on HEAD `5df03105b4c4feb4355dfd0b242010d85f9560b0`; it records the source inventory and tested inputs, and does not represent a clean committed HEAD or published-install acceptance.

Previous recorded acceptance: 2026-11-11; functions 664/696 (95.40%), lines 6,587/6,827 (96.48%), regions 10,464/10,941 (95.64%). Its full `ci-check.sh` run exited 0. See the [previous 2026-11-11 evidence](implementation-evidence-20261111T041239509Z-3c95c3f6.md), which identifies branch `codex/rer-20261111-xautoclaim` and baseline `30cfd469734664ff5d4770604abda9fdd8674289`; it does not state a tested HEAD or source seal. Those results describe that recorded candidate, not the current HEAD or published-install acceptance.

An earlier 2026-11-06 candidate source snapshot has a recorded passing full CI run, including the configured coverage gate; that record does not include an independent coverage percentage. See the [evidence for that earlier candidate](implementation-evidence-20261106T124838611Z-d575c20e.md) and [installation and validation status](design.md#installation-and-validation-status). The current RER implementation's final `ci-check.sh` run also exited 0 after Docker access was authorized and test-fixture issues were repaired. Earlier attempts failed when Docker was inaccessible; its final configured coverage task completed, but no independent percentage was retained, and `coverage-cfg-clippy` was disabled in repository configuration. See [current RER implementation evidence](implementation-evidence-rer-20261106.md). Neither candidate result establishes published-install acceptance. The 2026-11-04 coverage run and its package-verification failure below describe only that sealed snapshot; its unresolved registry dependency issue was unresolved for that snapshot and is not a statement of the current status.

## Historical coverage capture recorded on 2026-10-09

A separate instrumented test-suite capture recorded on 2026-10-09 reported that the full suite passed, but its coverage gate failed: functions were 516/545 (94.68%) against the 95% minimum; lines were 5,039/5,253 (95.93%) and regions 7,747/8,176 (94.75%), both above their gates. The cited raw LLVM report path was `/tmp/redis-provider-improvements-coverage.json`, with SHA256 `0ca405be9fec70b8b6381fbab02e9dc7a85d52e6f080e4737255ec89236e84e6`. That file is not available at the cited path for independent inspection. No source seal for this capture is recorded, so its relationship to any particular HEAD, including the current HEAD, cannot be established. These historical figures cannot be used to determine current test coverage, do not replace or revise the separately sealed historical CI evidence below, and do not establish a passing coverage gate or release readiness.

## Coverage measured on 2026-11-04

The standalone `sudo -n -u starfish -g docker ... ./.infra/bin/coverage.sh` run completed with exit status 0 on branch `codex/rbr-20261104`, based on provider HEAD `b8c2c51d7d70564fc6bc850f123db268aef41a1c`. It ran from 2026-11-04 13:01:00 UTC to 13:05:51 UTC with rustc/cargo 1.94.0, LLVM 21.1.8, and cargo-llvm-cov 0.9.1. The package coverage result passed all configured thresholds:

| Metric | Result | Gate |
| --- | ---: | ---: |
| Functions | 530/556 (95.32%) | at least 95% |
| Lines | 5,165/5,374 (96.11%) | above 90% |
| Regions | 8,014/8,435 (95.01%) | above 85% |

The sealed Rust source inventory contains 197 tracked `.rs` files; its canonical path/content manifest SHA256 is `4de83bcdfcef5ff0e71e3f4f1d146a2e1e8a1892d375f51a2bad5f8c3d53e334`. The inventory, reports, and tested-input metadata are persisted under `.infra/coverage/evidence-rbr-20261104/`. `tested-inputs.json` (SHA256 `782b73a65c6c513332c1cc673c4fc6a042ce35d5777f52e4fdad689e2b9e7013`) records provider/core/task HEADs, dirty-status path digests, and content hashes for their manifests/lockfiles plus CI, coverage, and package-validation settings. Its manifest hash is `6c48a652e10e23490ba85118ddfe4418a6a30e0fde45169ea0b0a01656ceba8c`; repository-state manifest hash is `7f203e8920e76de73c09d25d8b47bce9340f6528b3893036fa66b4ba0e339398`. Provider/core/task HEADs are `b8c2c51d7d70564fc6bc850f123db268aef41a1c`, `99cf32ab1b4ee517758e5b13e5f41df19573bbc8`, and `a29f3b93c2de884eaddf5fcd1bcb050874cf74ce`. The core checkout had two unrelated untracked design/plan files; they were preserved. The metadata's dirty-status digest was captured during evidence finalization after coverage; the Rust source inventory and tested-input hashes bind the measured code/config independently. Other artifact SHA256 values: `source-files.json` `6bd13e838a2dcf689ab02654552b404a185a4a3d4b58869e7ddea0290a103ff0`; `coverage.json` `7f2c7b5af121accd9d5d80e0aaa55a0cb4be0521bebf770ee50ebf4a28af8d2d`; `coverage.txt` `3ac7037f735114f5f4131b6af33b2575b6c6f164ce4eb9f17060c453a67cf822`; `lcov.info` `f823072cd775b0cfa7944977fc243241965e891f165dd2b971e53c7534a53b53`; and `cobertura.xml` `6f33ea4dcc1ffcc47b6e46f57407569e7a5ee40e6978af941ca371b557553343`.

The full `.infra/bin/ci-check.sh` run exited 1 in its package suite before reaching the configured coverage task. Package verification compiled the normalized archive against registry Redis `2.0.0-rc.1`, which lacks the fork's `redis::ConnectionConfig` and `AsyncConnectionConfig::set_max_response_bytes` APIs. This was the unresolved RBR-001 registry dependency issue for that 2026-11-04 snapshot; it is not a current-blocker determination. The separate coverage run establishes that the measured source snapshot met the coverage gate, but does not turn that snapshot's full CI run into a pass or establish published-install acceptance.

## Recorded CI evidence (2026-10-09)

The current provider version requirement is `^0.9`. The measurements in this section belong to the sealed, uncommitted implementation snapshot identified below; they do not measure the current HEAD. Root-level coverage artifacts from a different capture (including the 489/512 function summary) likewise describe only their own source snapshot and must not be presented as current HEAD coverage.

The full CI run recorded for 2026-10-09 (Asia/Shanghai) exited with status 0. Its clean package coverage measurement passed the then-current gates:

| Metric | Recorded snapshot result | Gate |
| --- | ---: | ---: |
| Functions | 508/534 (95.13%) | at least 95% |
| Lines | 4,865/5,063 (96.09%) | above 90% |
| Regions | 7,566/7,976 (94.86%) | above 85% |

The historical coverage run used `.infra/bin/ci-check.sh` → `project-hook` → `project-ci-check.sh` → `.infra/bin/coverage.sh`, selecting `qubit-event-bus-redis` with `--locked --all-features -- --test-threads=1`. The project hook was removed from this checkout's local CI configuration; the currently pinned shared v1 workflow still invokes the legacy hook path and remains a T36 migration dependency. The package-level totals include the source files selected by the coverage configuration; inline private tests and helpers in those files participate in LLVM summaries, so these metrics are not coverage of production declarations alone. Their denominator differs from the manual Rustdoc declaration count. The generated `coverage.json` and `ci-summary.json` agree on function, line and region totals. CI cleanup removed the raw profile report after successful collection.

`.infra/bin/coverage.sh` cleans profile data before building the instrumented examples and measuring coverage. The measurement used the uncommitted implementation on branch `codex/redis-provider-improvements-20261009`, based on baseline HEAD `214cca830b6e3c8ff03d28dd3545387e88057f55`. Its reproducible source seal is SHA256 `6b86ea82115554016bc3601eeff59881fdfb9f6665e01761fc5e8ffe5b95fd4b` over 202 sorted relative paths and file contents: Rust files under `src`, `tests`, `examples`, `benches` and `fuzz/fuzz_targets`; root `Cargo.lock`, `fuzz/Cargo.lock` and all fixture `Cargo.lock` files; root `Cargo.toml`; and `.infra/bin/coverage.sh` and `.infra/bin/ci-check.sh`. The local `qubit-event-bus` and `qubit-task` dependencies were pinned to commits `387f16df9a1b380946dd559ad7632c66b8c19fa1` and `87148632e07ce4136ca1db5eef78db3365f2c27a`. The archived manifest contents are unavailable for independent inspection, so the package version used for this historical run is unreviewed; the current provider version requirement is `^0.9`. These changes were unreleased at measurement time.

The coverage hook and full test suite passed, including the TLS transport, TLS Sentinel failover and downstream outbox TLS regressions. All nine configured feature variants passed: default, no default features, sync, async, sync+discovery, async+discovery, sync+conformance, async+conformance and all features. Full CI also passed style/Clippy/Rustdoc, README checks, release build, package verification and fuzz smoke checks. The dependency audit scanned 180 dependencies using the cached 1,295-advisory database; refreshing that database from GitHub failed due to a network error, so the audit did not use freshly fetched advisory data.

The run used `x86_64-unknown-linux-gnu`, rustc `1.94.0` (`4a4ef493e`, LLVM `21.1.8`), cargo-llvm-cov `0.8.6`, and the pinned style toolchain `nightly-2026-06-05`. Cargo resolved the pinned local event-bus checkout; this run does not establish registry availability.

| Artifact | SHA256 |
| --- | --- |
| `coverage.json` | `d920a0de2d6738a9cb5949f1e12c0271ecf9b86fbaadfc09aaf2737cd5c3bd32` |
| `ci-summary.json` | `5635b7354c2d561950e8d22002c1f9eb1da864b3b7be6fcf3780e46b8d7736f1` |

The reports were written to the repository root as `coverage.json` and `ci-summary.json`; the detailed `target/infra/coverage/raw.json` report was removed by CI artifact cleanup after successful collection.

## Earlier CI6 gaps in file summaries

Only these seven files have uncovered functions in the CI6 LLVM file summaries:

| Source file | Covered/total functions | Uncovered |
| --- | ---: | ---: |
| `src/async/async_redis_event_bus.rs` | 21/22 | 1 |
| `src/async/async_redis_event_bus_provider.rs` | 5/6 | 1 |
| `src/async/subscription.rs` | 56/58 | 2 |
| `src/sync/redis_event_bus.rs` | 19/20 | 1 |
| `src/sync/redis_event_bus_provider.rs` | 3/4 | 1 |
| `src/sync/subscription.rs` | 48/58 | 10 |
| `src/sync/subscription/internal/receive_command.rs` | 6/8 | 2 |

These counts sum to 18 uncovered functions in the 384/402 metric. File summaries can include closures and inline private tests/helpers; this is not a list of 18 production declarations. Raw zero-count compilation instances are not independent functions and must not replace these summary counts. The historical 4/293 source-group diagnosis below belongs to a separate snapshot.

The [guide](user_guide.md) and [design](design.md) explain the current error contract: after an unknown XACK, only the original settlement intent may be retried. Markdown acceptance extracts all ten Rust blocks from both languages and builds/runs isolated Cargo projects against real Redis. The [workload benchmark](connection-reuse-benchmark.md) records separate measured workload results; the ignored legacy manual benchmark is not their acceptance run.

## Pre-final diagnostic attempts

CI3 passed 285 coverage-hook tests with one ignored benchmark, then failed the function gate: 335/383 (87.47%); lines were 3,112/3,356 (92.73%) and regions 4,651/5,098 (91.23%). It exited with status 1 before processed reports and dependency audit. CI4 completed with status 0, but its coverage included 26 old and 26 current profiles; those metrics do not establish fresh coverage. CI5 exited with status 1 during admission-test connection setup, before coverage. Increasing both admission fixtures' setup budget to 3,000 ms was followed by two passing focused regressions and the successful clean CI6 run above.

## Historical report provenance

The 306/312, 2,910/3,038 and 4,591/4,812 measurements below were recorded in commit `0dc7a551f0c91d57d612d78644c8258671b0ca56`, using a local patch of the unpublished upstream `qubit-event-bus` 0.15.0 snapshot. The separate 293-function analysis was recorded in commit `1f833e944a53cdbeb7c8ffd571ca6dea6390cf5f`. Their original raw reports were not independently revalidated during this refactor; their denominators describe different source snapshots. The historical Retry-after-failure description cannot establish safety after an unknown XACK.

## Historical coverage: candidate snapshot (package version unreviewed)

The current provider version requirement is `^0.9`; the original manifest for this historical candidate measurement has not been recovered or verified. Its package version is therefore unreviewed, and the table records only the historical metrics:

| Metric | Historical candidate snapshot | Required |
| --- | ---: | ---: |
| Functions | 306/312 (98.08%) | at least 95% |
| Lines | 2,910/3,038 (95.79%) | above 90% |
| Regions | 4,591/4,812 (95.41%) | above 85% |

The historical report records that all three coverage thresholds passed. Function/line/region totals came from
the then-current `.infra/bin/ci-check.sh` coverage run. Region counts can vary slightly between runs
because deadline and recovery interval tests exercise timed paths.

Verification on 2026-09-29 used `./.infra/bin/align-ci.sh` followed by the full
`./.infra/bin/ci-check.sh`, with the repository's pinned toolchains and default test
concurrency. The run covered the default/all-feature test suite, the feature
matrix, strict Clippy/Rustdoc, package verification, coverage, and dependency
security checks. The report records that all thresholds passed. That run used the isolated local Cargo
patch for the unpublished `qubit-event-bus` 0.15.0 snapshot; it does not establish
registry availability. At the time of that measurement, the manual connection-reuse benchmark was not rerun;
the benchmark data cited by the historical report belonged to an earlier snapshot.

## Historical follow-up: the 293-function snapshot

That measurement’s detailed LLVM JSON report path was `target/infra/coverage/raw.json`. Its function
records include compiler-generated error-mapping closures and separate
compilation instances of the same source function. To find genuinely uncovered
functions, group records by source file and their first region's start/end
coordinates, and retain only groups whose instances all have zero execution
counts. Counting every zero-count instance individually overstates the gap.

This analysis identified 26 initially uncovered source functions/closures:

| Source and behavior | Initially uncovered | Covered by the follow-up |
| --- | ---: | ---: |
| Sync subscription: timeout overflow, invalid claim reply, XPENDING command/parser errors, XRANGE failure, tombstone acknowledgement failure, pending/nonblocking XREADGROUP failures | 8 | 8 |
| Async subscription: the same paths, deferred-claim filtering, blocking XREADGROUP failure, settlement reconnection failure | 11 | 11 |
| Sync/async bus: failed reconnection during XGROUP retry | 2 | 2 |
| Standalone client: poisoned pool lock | 1 | 1 |
| Sync/async bus: JSON serialization and consumer identity generation error mappings | 4 | 0 |

The recovery fix introduces one additional, exercised filtering closure, giving
that snapshot’s function total of 293.

## Historical fault tests

`tests/redis_fault_tests.rs` tests the public SPI through actual Redis client TCP
connections. `tests/support/scripted_redis.rs` binds an ephemeral local socket,
checks the ordered application commands, and returns explicit RESP2 responses
or disconnects before replying. Client setup commands are handled separately.
The fixture verifies that its entire script was consumed, records unexpected
commands, bounds socket I/O, and shuts down and joins all connection workers.

The tests check exact SPI operation, resource, retry policy and sanitized error
category. Raw Redis diagnostics and nested error sources must not escape. After
each recoverable receive fault, a healthy receive must succeed on the same
subscription. Separate scripts cover transport retry with identical group
creation arguments, failed reconnection, and failed settlement followed by a
Retry disposition on the still-unapplied token. Timeout overflow must fail
before issuing recovery commands.

The existing pool-poisoning test originally constructed a client without a
standalone endpoint. That client took the missing-Sentinel path, so the assertion
passed without checking the poisoned pool. It now constructs a standalone client
and asserts the pool-specific error.

Docker-backed Redis 6.2/7 tests remain responsible for real Redis behavior,
durability, Sentinel promotion, quarantine scripts and ownership semantics.
Their read-error regressions also verify recovery after a server restart and
consumer-group reconstruction.

## Historical recovery defect discovered by the tests

A Redis 7 claim reply can contain a live claimed record together with deleted
pending IDs. The receiver reports a gap first and retains the live record for
the next receive. The sync implementation held a temporary recovery mutex guard
across a chained condition and attempted to acquire the same mutex again when
delivering that retained record. This deadlocked the second receive.

The regression failed with a bounded completion timeout before the fix. The
sync implementation now takes and filters the deferred record under one scoped
guard, then releases the guard before decoding and updating delivery state.
Sync and async regressions both verify that the retained record is delivered
after the gap without another Redis read.

## Historical four uncovered mappings

The remaining zero-count groups are in `publish` and `subscribe` in both bus
implementations:

- The JSON serialization failure mapping for the fixed `WireFields` record. Its
  strings, integers, optional strings and byte arrays serialize successfully in
  the historical wire format; Redis protocol fault injection cannot induce this
  local serialization error.
- The consumer identity failure mapping for an unavailable operating-system
  entropy source. Normal UUID generation is covered; operating-system entropy
  failure is not induced by these tests.

These mappings remain as defensive error handling. They account for 4/293
functions, while the unchanged 95% function gate passed for that historical snapshot. No production injection
interface is needed to exercise the Redis transport and protocol failures.

## 2026-10-13 implementation plan run

The full `.infra/bin/ci-check.sh` run exited 0 on the implementation candidate. It included style, Clippy, lockfile checks, build, all nine configured feature variants, Markdown documentation examples against Redis, package verification, fuzz smoke, coverage, and the dependency audit. Coverage passed all configured gates:

| Metric | Result | Gate |
| --- | ---: | ---: |
| Functions | 522/548 (95.26%) | at least 95% |
| Lines | 5,087/5,291 (96.14%) | above 90% |
| Regions | 7,827/8,240 (94.99%) | above 85% |

The full run used the local `qubit-redis` source patch solely to build the unpublished dependency. It proves the local candidate and its tests, not a clean registry install. The crates.io index did not resolve `qubit-redis` or `qubit-event-bus-redis` during this task. No package was published. The README therefore continues to disclose that the registry path has not been verified. The audit refreshed its advisory database from GitHub and scanned 164 locked dependencies.

The first full CI attempt exposed an intermittent scheduling assertion in a sync transport test under concurrent builds. Increasing that test's gate wait from one to three seconds fixed the test's scheduling budget; the isolated test and complete no-default sync workspace suite passed, followed by the successful full CI run. No production behavior was changed for this adjustment.
