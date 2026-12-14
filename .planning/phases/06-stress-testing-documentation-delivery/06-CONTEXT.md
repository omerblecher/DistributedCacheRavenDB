# Phase 6: Stress Testing, Documentation & Delivery - Context

**Gathered:** 2026-12-14
**Status:** Ready for planning

<domain>
## Phase Boundary

Phases 1-5 built and proved every individual guarantee (framing, store concurrency, primary writes, replication/backpressure, convergence/reconnect, read-your-writes) in isolation, phase by phase. Phase 6 does three things, in order: (1) adds one new genuinely concurrent multi-node stress test that exercises several guarantees *simultaneously* rather than one at a time — something no prior phase's tests do; (2) writes the two graded deliverable documents, DESIGN.md and README.md; (3) delivers a clean, buildable, pushed repository.

No new product capability is added — `src/` gets no new runtime behavior in this phase (the stress test lives entirely in `tests/`). This phase is proof-and-packaging, not feature work.

Maps to requirements: **GUAR-01, TEST-01, TEST-02, DOC-01, DOC-02, DELIV-01, DELIV-02**.

**Important scouted fact carried into this phase:** `src/` is already at **1,938 lines**, past the ~1,500 hard ceiling stated in PROJECT.md/CLAUDE.md (the ceiling applies to source, not tests — the new stress test does not count against it). The test suite already has **61 test facts across 18 files** in `tests/DistributedCache.Tests/`, far more than the assignment's "3-5 meaningful tests" framing. Both facts are addressed explicitly in the decisions below rather than ignored.

</domain>

<decisions>
## Implementation Decisions

### Test suite scope (TEST-01, TEST-02)
- **D-41:** Keep all 61 existing test facts as-is — do not prune or delete any of them. They are real regression coverage earned across Phases 1-5, already reviewed and merged. Do not reorganize the 18 files into fewer classes either; file structure stays as-is.
- **D-42:** Designate exactly **5 specific test facts** as "the 3-5 the assignment asks for" and name them explicitly in DESIGN.md's test section, each tied to one stated guarantee:
  1. Happy-path SET/GET/DEL across nodes — from `PrimaryWriteTests`/`LocalReadTests`
  2. Reconnect + convergence with re-delivery of already-applied ops — from `ReplicationReconnectTests`/`ReplicationRedeliveryTests`
  3. Read-your-writes under injected replication delay — from `ReadYourWritesTests`
  4. Degraded-replica correctness — from `ReadYourWritesSeveredReplicaTests` or `ReadYourWritesStoppedReplicaTests`
  5. The new concurrent multi-node stress test (D-43) — satisfies "concurrent cross-node access" and the standalone stress success criterion in one test
  The other 56 facts are framed in DESIGN.md as supporting depth from incremental phase development, not as padding — this is a deliberate reconciliation of "61 tests exist" with "the assignment asked for 3-5," stated plainly rather than left implicit (consistent with GUAR-01's spirit).
- Exact file/method names for items 1-4 above are Claude's discretion at planning time — the mapping by guarantee is locked, the exact existing test method chosen to represent it is not.

### Stress test design (Success Criterion 1)
- **D-43:** New stress test lives in `tests/DistributedCache.Tests/` (exact filename Claude's discretion, e.g. `ConcurrentStressTests.cs`). Shape:
  - **Concurrency:** ~20-50 concurrent client tasks (exact count Claude's discretion within that range — enough to stress the lock/channel paths without flaking on a loopback-in-one-process setup).
  - **Node targeting:** SET/DEL only ever issued against the Primary (per PRIM-01's write-only-on-primary rule — the test must not attempt a write against a Replica and expect success); GET issued against a mix of Primary and both Replicas.
  - **Key shape:** a mix of **shared keys** (multiple tasks writing/reading the same key — genuinely races on the same `ConcurrentDictionary` entry, proving STORE-01's no-data-races claim) and **disjoint keys** (one key per task, enabling deterministic final-value assertions).
  - **Duration/volume:** enough operations per task that the shared-key race window is real (exact iteration count Claude's discretion).
- **D-44:** End-of-test assertions (all four, not a subset):
  1. The whole test completes within a bounded timeout — proves no deadlock.
  2. Every disjoint-key write is readable with its exact expected value from every node, after a bounded read-your-writes-aware wait — proves no lost writes.
  3. No task throws/faults during the run — proves no race corrupted internal state.
  4. All 3 nodes' views of the shared keys eventually converge to the same `(value, seq)` — proves cross-node consistency under concurrent load.

### DESIGN.md content (GUAR-01, DOC-02, Success Criteria 3-5)
- **D-45:** Voice and length: first-person ("I chose X because Y"), ~1.5 pages, Claude drafts the full document from the locked Key Decisions table (PROJECT.md) and this discussion; user reviews/edits before submission.
- **D-46:** "What was deliberately left out" section: pulled directly from REQUIREMENTS.md's v2 list — leader election/failover, dynamic membership, ack-based replay-log pruning (REPL-V2-01), TLS/auth, persistence, TTL/eviction, per-request consistency levels (CACHE-V2-02), protocol versioning/binary encoding, metrics/observability. One line per item: what + why deferred. Short, not padded — matches Success Criterion 5.
- **D-47:** "Awkward testing scenarios" section names: proving REPL-02/REPL-03's backpressure claims deterministically required test-only seams (`BeforeSend`/`BeforeHandle`) rather than relying on real network delay, because loopback TCP is too fast to reliably stall naturally — this was the genuinely awkward part. Also worth one line: a "slow" vs. "disconnected" replica is intentionally unobservable by design (Phase 3 D-23), making some failure-mode tests inherently indirect rather than directly triggerable.
- **D-48:** The line-budget overage (src/ at 1,938 vs. the ~1,500 ceiling) is addressed directly and briefly in the "what I'd change with more time" section — one to two sentences acknowledging the ceiling was exceeded, roughly naming where the growth came from (reconnect/RYW infrastructure, the test-seam surface added across Phases 3-5), and what would be trimmed in a second pass. Not hidden, not dwelt on.
- **D-49:** "What I'd change with more time" contains exactly two items: (1) the D-48 line-budget note, (2) REPL-V2-01 (ack-based high-water mark / replay-log pruning) as the single most concrete "next thing I'd build" — already the most load-bearing deferred item per REQUIREMENTS.md v2, so it's a specific answer rather than generic hand-waving. Per Success Criterion 4/5, keep this list exactly this short.
- **D-50:** The four GUAR-01 decisions (read-your-writes mechanism, `Wait` backpressure full-mode policy, degraded-replica handling, no-pruning replay-log retention) each get an explicit "what a client can/cannot rely on" sentence — content for these four is already fully determined by locked decisions D-24/D-25 (Phase 3), D-28/D-33 (Phase 4), and D-34/D-37/D-40 (Phase 5); this phase only writes the sentences, it does not re-decide anything.

### Repo delivery hygiene (DELIV-01, DELIV-02, DOC-01)
- **D-51:** `RavenDB-Assignment-Distributed-Cache-v2.pdf` (currently untracked in repo root) gets added to `.gitignore` — it's RavenDB's own assignment document, not a work product, and should not be redistributed in a repo the RavenDB team will clone/review. Stays on local disk, never committed.
- **D-52:** README.md goes beyond DOC-01's literal minimum by exactly one paragraph: build/test steps (clone → `dotnet build` → `dotnet test`, .NET 8 SDK prerequisite) plus a single short paragraph stating what the system is (3-node primary/replica cache over raw TCP) so a reviewer has orientation before opening DESIGN.md. Does not duplicate DESIGN.md's content beyond that one orienting paragraph.
- **D-53:** The final `git push` to `https://github.com/omerblecher/DistributedCacheRavenDB` (DELIV-02) is NOT automated by the executor. Claude commits locally throughout Phase 6 execution per the usual GSD atomic-commit discipline, but the user runs or explicitly confirms the final push themselves — pushing to a remote the RavenDB team will review is a one-way, visible action.

### Claude's Discretion
- Exact filename for the new stress test (D-43).
- Exact concurrent-task count within 20-50, and exact iteration count per task (D-43).
- Exact existing test method/file chosen to represent each of D-42's 4 non-stress guarantee mappings.
- Exact bounded timeout values used in the stress test's deadlock-proof assertion (D-44).

</decisions>

<canonical_refs>
## Canonical References

**Downstream agents MUST read these before planning or implementing.**

### Assignment source
- `RavenDB-Assignment-Distributed-Cache-v2.pdf` — original assignment brief (untracked, local only, and per D-51 will be gitignored during this phase). Grounds GUAR-01/TEST-01/TEST-02/DOC-01/DOC-02/DELIV-01/DELIV-02.

### Project planning docs
- `.planning/PROJECT.md` — Core Value; the full locked Key Decisions table (D-24/D-25, D-28/D-33, D-34/D-37/D-40 among others) that DESIGN.md's GUAR-01 section must restate in "what a client can/cannot rely on" language, not re-decide.
- `.planning/REQUIREMENTS.md` — `GUAR-01`, `TEST-01`, `TEST-02`, `DOC-01`, `DOC-02`, `DELIV-01`, `DELIV-02` (this phase's requirements, full acceptance language); the entire v2 Requirements section (source for D-46's "deliberately left out" list, especially `REPL-V2-01` which D-49 names explicitly).
- `.planning/ROADMAP.md` §Phase 6 — phase goal and the seven success criteria this plan must satisfy.
- `.planning/STATE.md` — session continuity; Phase 6 is the final phase of the v1.0 milestone.

### Stack guidance
- `CLAUDE.md` §What NOT to Use — `Thread.Sleep`/`Task.Delay`-based test synchronization is banned; the stress test's bounded-timeout deadlock check and convergence wait must use real completion signals (`WaitForAppliedSeqAsync`, `TaskCompletionSource`, bounded `CancellationTokenSource`), not sleeps.
- `CLAUDE.md` §Constraints — the ~400-600 target / ~1,500 hard ceiling line budget, already exceeded per D-48; `CLAUDE.md` is also the source grounding D-48/D-49's framing that naming an over-build is expected, not optional.

### Phase 3 — locked building blocks (backpressure/observability this phase's stress test and DESIGN.md section reuse)
- `.planning/phases/03-replication-backpressure/03-CONTEXT.md` — D-24 (channel capacity 256, `Wait` mode — the GUAR-01 backpressure decision DESIGN.md states plainly), D-27 (per-replica `Lag`/`ChannelCount`/`IsChannelFull` observability, usable by the stress test to assert convergence/backpressure state directly rather than inferring from timing).
- `src/DistributedCache/Networking/ReplicationSender.cs` — `BeforeSend` (D-47's cited deterministic test seam).

### Phase 4 — locked building blocks (reconnect/convergence the designated test #2 proves)
- `.planning/phases/04-convergence-reconnect/04-CONTEXT.md` — D-28/D-33 (retry-forever reconnect, live/clearable `IsConnectionFaulted` — the GUAR-01 degraded-replica-handling decision), D-30/D-31 (severed-connection-only disconnect semantics — why "slow vs. disconnected" is unobservable by design, cited in D-47).
- `src/DistributedCache/Networking/NodeServer.cs` — `BeforeHandle` (D-47's other cited test seam), `ActiveClientsSnapshot`/`StopAsync` (degraded-replica test triggers reused as-is if the stress test needs to simulate a down replica).

### Phase 5 — locked building blocks (read-your-writes this phase's designated tests #3/#4 and stress assertions reuse)
- `.planning/phases/05-read-your-writes/05-CONTEXT.md` — D-34 (ratcheting read-token), D-37/D-38 (bounded-wait timeout, ~1s), D-40 (`NotCaughtUp` status) — all three are GUAR-01 decisions DESIGN.md states plainly; the stress test's "every disjoint-key write readable from every node" assertion (D-44.2) reuses the same bounded-wait mechanism as read-your-writes, not a new polling loop.
- `src/DistributedCache/Networking/CacheClient.cs` — `GetAsync`/`SetAsync`/`DelAsync` (the stress test's client tasks drive the system exclusively through this class, same as every other test).
- `src/DistributedCache/Storage/KeyValueStore.cs` — `WaitForAppliedSeqAsync`, `LastAppliedSeq` (the stress test's convergence-check assertion reads these directly on all 3 nodes' stores).

### Existing test infrastructure (reused, not rebuilt)
- `tests/DistributedCache.Tests/NodeClusterFixture.cs` + `NodeClusterCollection.cs` — the stress test is a new test class in the same fixture/collection as every other test; no new test infrastructure needed.
- `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs`, `ReplicationDisconnectedReplicaTests.cs` — existing precedent for asserting backpressure/disconnected-replica state via the D-27 observability surface, directly relevant to the stress test's convergence assertions.

</canonical_refs>

<code_context>
## Existing Code Insights

### Reusable Assets
- `CacheClient` — the stress test's ~20-50 concurrent tasks each drive the system through this class exactly like every other existing test; no new client-side code needed.
- `KeyValueStore.WaitForAppliedSeqAsync`/`LastAppliedSeq` — directly reusable for the stress test's bounded-wait-then-assert pattern on both disjoint-key lost-write checks and shared-key convergence checks.
- `ReplicationSender.BeforeSend` / `NodeServer.BeforeHandle` — existing deterministic test seams; D-47's DESIGN.md narrative cites these as the solution to the "can't reliably stall loopback TCP" awkwardness, and the stress test may reuse them if any deliberate slowdown is needed.

### Established Patterns
- `[Collection("NodeCluster")]` + `NodeClusterFixture`, fixed ports, test-parallelization-disabled (Phase 2 D-20/D-21) — the new stress test class follows this same convention, no new fixture.
- Status-based (not exception-based) negative outcomes (`NotFound`, `NotPrimary`, `NotCaughtUp`) — the stress test's "no task throws/faults" assertion (D-44.3) is specifically about unexpected exceptions, not these expected status codes.
- Named constants for timing/capacity decisions — any new stress-test-specific constant (task count, iteration count, timeout) follows the same convention as `ChannelCapacity`/`ReadYourWritesTimeout`.

### Integration Points
- No `src/` integration points — this phase's only code change is the new test file in `tests/DistributedCache.Tests/`.
- Repo root: `.gitignore` gains an entry for the assignment PDF (D-51); `README.md` and `DESIGN.md` are new files at repo root.

</code_context>

<specifics>
## Specific Ideas

- The user confirmed every "Recommended" option across all four discussed areas (test suite scope, stress test design, DESIGN.md content, repo delivery hygiene) — this phase, like Phase 5, has unusually low ambiguity because the scouted facts (61 tests, 1,938-line src/, untracked PDF) made the real trade-offs concrete enough to resolve directly rather than needing open-ended exploration.
- Worth remembering for DESIGN.md's opening framing: this phase's core narrative is reconciliation — reconciling "61 tests exist" with "assignment asked for 3-5" (D-41/D-42), and reconciling "line ceiling exceeded" with "over-build should be named, not hidden" (D-48). Both are explicit, stated choices, which is itself evidence for GUAR-01's "deliberate, not accidental" framing.

</specifics>

<deferred>
## Deferred Ideas

None — discussion stayed within phase scope. No scope creep was raised during this discussion.

</deferred>

---

*Phase: 6-Stress Testing, Documentation & Delivery*
*Context gathered: 2026-12-14*
