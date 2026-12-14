---
phase: 04-convergence-reconnect
verified: 2026-12-14T12:00:00Z
status: passed
score: 12/12 must-haves verified
overrides_applied: 0
re_verification:
  previous_status: gaps_found
  previous_score: 10/12
  gaps_closed:
    - "Any NodeServer, Primary or Replica, answers Op.Hello with ResponseStatus.Ok + its own LastAppliedSeq + the caller's RequestId (CR-02) -- NodeServer.cs:203 now excludes Op.Hello from the inline fast-path condition; proven by a new raw-socket regression fact that fails if the exclusion is reverted"
    - "A faulted replication connection is retried forever on a fixed short delay, with no bounded attempt count and no terminal permanently-down state (CR-01) -- ReplicationSender.cs now catches ProtocolException in RunConnectionLoopAsync's fault chain; proven by a new fake-replica regression fact that fails if the catch clause is reverted"
  gaps_remaining: []
  regressions: []
human_verification:
  - test: "Run `dotnet run --project src/DistributedCache`, confirm the bootstrap prints both the channel capacity and the reconnect delay for each replica, then Ctrl+C and confirm the process exits cleanly without hanging on a reconnect-in-progress."
    expected: "Console output names both ReplicationSender.ChannelCapacity and ReplicationSender.ReconnectDelay for ReplicaB and ReplicaC, and the process exits promptly on Ctrl+C with no hang."
    why_human: "Requires an interactive terminal and observing process exit behavior. Carried forward unchanged from the prior verification -- neither 04-04-PLAN.md nor 04-05-PLAN.md touched Program.cs or performed this check; 04-03-SUMMARY.md explicitly recorded it as not performed by the executing agent and it remains unperformed."
    result: "PASS (confirmed 2026-12-14, see 04-HUMAN-UAT.md) -- console printed 'Primary -> ReplicaB replication connected (channel capacity 256, reconnect delay 00:00:00.2500000)' and the matching ReplicaC line; Ctrl+C returned control to the shell immediately with no hang."
---

# Phase 4: Convergence & Reconnect Verification Report

**Phase Goal:** A replica that falls behind or disconnects and later reconnects converges to the Primary's current state, safely tolerating redelivery of operations it already applied
**Verified:** 2026-12-14
**Status:** human_needed
**Re-verification:** Yes — after gap closure (04-04-PLAN.md / 04-05-PLAN.md)

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | Any NodeServer answers `Op.Hello` with `Ok` + its own `LastAppliedSeq` + the caller's `RequestId`, always producing a reply (never silently dropped), regardless of the `Seq` the Hello carries | ✓ VERIFIED (gap closed) | `NodeServer.cs:203` now reads `if (!_isPrimary && request.Op != Op.Get && request.Op != Op.Hello && request.Seq > 0)` — Hello can no longer enter the inline-and-discard branch for any `Seq`. The stale "Handle always returns null for Seq > 0" comment is gone (`grep` returns 0 matches). New regression fact `NodeServerTests.Hello_WithNonzeroSeqOnReplicaOverRawSocket_StillRepliesInsteadOfHanging` sends `CacheRequest(Op.Hello, "", null, 5, 99)` against a Replica seeded to `LastAppliedSeq == 7` and asserts `(Ok, null, 7, 99)` is returned, `LastAppliedSeq` unchanged, and the connection survives. SUMMARY records a red-state proof: with the exclusion reverted, the fact fails on its 5s deadlock guard with `OperationCanceledException`. |
| 2 | Primary replays exactly the operations the replica missed, resuming from the replica's own Hello-reported cursor, not from 0 and not from a stale channel's leftover position | ✓ VERIFIED (no regression) | `ReplicationSender.cs:256-268` (`ConnectAndHandshakeAsync`, clamped cursor) unchanged by both gap-closure plans; `ReplicationReconnectTests` still passes (2/2 in targeted re-run). |
| 3 | Replica's state matches Primary's current state after reconnect (exact convergence, not merely "close") | ✓ VERIFIED (no regression) | `ReplicationReconnectTests` unchanged and passing. |
| 4 | A faulted replication connection is retried forever on a fixed short delay, with no bounded attempt count and no terminal permanently-down state (D-28) | ✓ VERIFIED (gap closed) | `ReplicationSender.cs:358-378` now has `catch (ProtocolException) { attemptFailed = true; }` in `RunConnectionLoopAsync`'s fault chain, with doc-comment corrections on both `RunConnectionLoopAsync` (line 279) and `RunSenderAsync` (lines 483-485) naming `ProtocolException` in the fault catalog. New fact `ReplicationProtocolFaultTests.MalformedHelloResponseOnReconnect_DoesNotKillTheRetryForeverSupervisor` drives a real `ProtocolException` through a live sender's handshake read via a hand-rolled fake replica (bare 4-byte length-prefix-of-0 frame) and asserts the supervisor survives (3rd accepted connection, `ReconnectAttempts >= 2`), resumes delivering ops (`HighestSeqReceived >= recoverySeq`), and clears `IsConnectionFaulted`. SUMMARY records a red-state proof: with the clause disabled via `when (false)`, the fact fails on its 30s deadlock guard. |
| 5 | `IsConnectionFaulted` is true while down/retrying and false again once reconnected (D-33) | ✓ VERIFIED (no regression) | Unchanged; `ReplicationReconnectTests` still passes. |
| 6 | `ReconnectAttempts` is 0 for an undisturbed connection and >0 after a real reconnect (D-32) | ✓ VERIFIED (no regression) | Unchanged; targeted test run passes. |
| 7 | `StartAsync` returns only after the first connect + Hello handshake completes | ✓ VERIFIED (no regression) | `ReplicationSender.cs:216-224` unchanged. |
| 8 | `DisposeAsync` stops a reconnect-in-progress without hanging | ✓ VERIFIED (no regression) | `ReplicationSender.cs:527-551` unchanged. |
| 9 | Re-delivering an already-applied seq is a safe no-op for SET and DEL alike, with no per-operation-type dedup logic | ✓ VERIFIED (no regression) | `ReplicationRedeliveryTests` unchanged and passing (2/2 in targeted run). |
| 10 | Primary retains its in-memory replay log for the life of the process; a replica reconnecting after many writes catches up fully with no gaps | ✓ VERIFIED (no regression) | `ReplicationReconnectTests` gapless-catch-up fact unchanged. |
| 11 | `ActiveClientsSnapshot` test seam lets a test sever exactly one accepted connection without stopping the listener or store (D-31) | ✓ VERIFIED (no regression) | `NodeServer.cs:89-98` unchanged. |
| 12 | No source or test comment still claims there is no reconnect path or that a faulted sender is permanently faulted | ✓ VERIFIED (no regression) | `grep` for the stale phrases returns no matches. |

**Score:** 12/12 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `src/DistributedCache/Networking/NodeServer.cs` | Hello excluded from inline fast-path; no false "always null" claim | ✓ VERIFIED | `request.Op != Op.Hello` present exactly once on the routing line (line 203); both stale comments removed; `Handle`'s `<summary>` extended with the end-to-end invariant (lines 323-327). |
| `src/DistributedCache/Networking/ReplicationSender.cs` | `ProtocolException` in fault-classification catch chain | ✓ VERIFIED | `catch (ProtocolException)` present exactly once (line 358), inside `RunConnectionLoopAsync`, between `catch (ObjectDisposedException)` and `finally`; body is `attemptFailed = true;` only; both doc comments updated. |
| `tests/DistributedCache.Tests/ReplicationProtocolFaultTests.cs` | Regression fact for CR-01 | ✓ VERIFIED | File exists, 1 fact, fake-replica harness on ephemeral port, asserts `ReconnectAttempts`/`AcceptedConnections`/`HighestSeqReceived`/`IsConnectionFaulted`; no `Task.Delay`/`Thread.Sleep`; uses `ReplicationTestWaits.UntilAsync`. Test passes. |
| `tests/DistributedCache.Tests/NodeServerTests.cs` | Regression fact for CR-02 | ✓ VERIFIED | New fact `Hello_WithNonzeroSeqOnReplicaOverRawSocket_StillRepliesInsteadOfHanging` present and passing; pre-existing Hello fact unchanged. |
| `src/DistributedCache/Protocol/Messages.cs` | `Op.Hello` present, unchanged | ✓ VERIFIED | Untouched by both gap-closure plans (confirmed neither plan's `files_modified` lists it). |
| `src/DistributedCache/Program.cs` | Bootstrap comment/console output naming D-28 constants | ✓ VERIFIED (unchanged) | Lines 23, 34-35 unchanged; the one open item is the interactive Ctrl+C human-check (see Human Verification). |

### Key Link Verification

| From | To | Via | Status | Details |
|------|-----|-----|--------|---------|
| `NodeServer.HandleConnectionAsync` (routing) | `NodeServer.Handle`'s `Op.Hello` branch | `request.Op != Op.Hello` excludes Hello from the inline-and-discard path | ✓ WIRED | Line 203; every Hello now reaches the pipelined `Task.Run` dispatch whose `if (response is not null)` guard (line 276) enqueues the real reply. |
| `ReplicationSender.RunConnectionLoopAsync` | `MessageFraming.ProtocolException` | `catch (ProtocolException)` classifies it as a retryable per-attempt fault | ✓ WIRED | Line 358; `finally` block (lines 379-421) performs the same fault bookkeeping/retry scheduling as every other connection fault. |
| `ReplicationProtocolFaultTests` | `ReplicationSender` | Fake replica injects a malformed frame on connection 2, asserts recovery via connection 3 | ✓ WIRED | Test passes; red-state proof documented in 04-04-SUMMARY.md. |
| `NodeServerTests` | `NodeServer` | Raw socket sends `Op.Hello` with `Seq: 5`, asserts real `(Ok, 7, 99)` reply | ✓ WIRED | Test passes; red-state proof documented in 04-05-SUMMARY.md. |
| `ReplicationReconnectTests` / `ReplicationRedeliveryTests` | pre-existing mechanisms | Unaffected by either gap-closure plan | ✓ WIRED (no regression) | Confirmed via targeted re-run (`dotnet test --filter "FullyQualifiedName~ReplicationReconnectTests|FullyQualifiedName~ReplicationRedeliveryTests"` → 2/2 passed) and full suite (57/57 passed). |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| CONV-01 | 04-01, 04-02, 04-03, 04-05 | Hello handshake on reconnect; Primary replays missed operations so replica converges | ✓ SATISFIED | Replay/convergence mechanism proven over real sockets (Truths 2-3, 6-8, 11); the Hello answerer's documented contract now holds for any `Seq` (Truth 1, CR-02 closed). |
| CONV-02 | 04-03 | Idempotent apply: re-delivery of an already-applied seq is a safe no-op, not per-op-type dedup | ✓ SATISFIED | Unaffected by gap closure; `ReplicationRedeliveryTests` still passes. |
| CONV-03 | 04-02, 04-03, 04-04 | Primary retains in-memory replay log for life of process; replica catches up with no gaps | ✓ SATISFIED | Gapless catch-up proven (Truth 10); the "retry forever, no terminal permanently-down state" mechanism now holds under the previously-reachable `ProtocolException` condition (Truth 4, CR-01 closed). |

No orphaned requirements: REQUIREMENTS.md maps only CONV-01/02/03 to Phase 4, and both gap-closure plans declare `requirements:` frontmatter (`[CONV-01, CONV-03]` for 04-04, `[CONV-01]` for 04-05) matching the gaps they close. Note (informational, not a code gap): `.planning/REQUIREMENTS.md` lines 33-35/124-126 still show CONV-01/02/03 as unchecked/"Pending" — this is a tracking-document staleness issue, not evidence against the implementation, which this report verifies directly against source and tests.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|------|------|---------|----------|--------|
| `src/DistributedCache/Networking/ReplicationSender.cs` | 256-268 | `ConnectAndHandshakeAsync` still leaks the `TcpClient` on a failed connect/handshake (no try/catch/dispose) | ⚠️ Warning | WR-01, unchanged — leaks a socket handle per failed reconnect attempt over a long real outage. Explicitly deferred by both gap-closure plans as out of scope; does not block the phase goal. |
| `src/DistributedCache/Networking/NodeServer.cs` | 240, 264 | Inline replicated-apply path's and the pipelined dispatch's `catch (Exception)` swallow with zero logging | ⚠️ Warning | WR-02, unchanged — a real `ApplyReplicated`/`Handle` failure on the inline path is still invisible (no console output). Explicitly deferred by 04-05-PLAN.md as out of scope; does not block the phase goal (CR-02's routing defect, which this WR-02 comment is adjacent to, is fixed). |
| `src/DistributedCache/Networking/ReplicationSender.cs` | 101-102, 311-312, 507, 524 | `_tcpClient`/`_stream` are plain fields written by the supervisor task and read cross-thread in `DisposeAsync` without `volatile`/`Interlocked` | ⚠️ Warning | WR-03, unchanged — low practical risk on x86/x64 today; non-blocking. |
| `src/DistributedCache/Networking/ReplicationSender.cs` | 411, 540 | `TimeSpan.FromSeconds(2)` teardown-drain timeout duplicated as a magic number | ℹ️ Info | IN-01, unchanged — cosmetic. |

No `TBD`/`FIXME`/`XXX` debt markers found in any file modified by this phase or its gap-closure plans.

### Behavioral Spot-Checks

| Behavior | Command | Result | Status |
|----------|---------|--------|--------|
| `catch (ProtocolException)` exists exactly once, in the right place | `grep -n "catch (ProtocolException)" src/DistributedCache/Networking/ReplicationSender.cs` | 1 match at line 358, inside `RunConnectionLoopAsync` | ✓ PASS |
| Stale "always null" claims removed | `grep -c "Handle always returns null for Seq > 0\|Always null here" src/DistributedCache/Networking/NodeServer.cs` | 0 | ✓ PASS |
| Build is clean | `dotnet build -warnaserror` | 0 Warnings, 0 Errors | ✓ PASS |
| Full test suite green, including both new regression facts | `dotnet test` | `Failed: 0, Passed: 57, Skipped: 0` | ✓ PASS |
| Targeted regression check on previously-passing reconnect/redelivery facts | `dotnet test --filter "FullyQualifiedName~ReplicationReconnectTests\|FullyQualifiedName~ReplicationRedeliveryTests"` | `Failed: 0, Passed: 2` | ✓ PASS |
| Commits referenced in both SUMMARYs exist | `git log --oneline` | `077f1ae`, `cdc9622`, `90a7b08`, `27423df` all present | ✓ PASS |

### Human Verification Required

### 1. Bootstrap announces tuning constants and shuts down cleanly

**Test:** Run `dotnet run --project src/DistributedCache`, confirm the bootstrap prints both the channel capacity and the reconnect delay for each replica, then press `Ctrl+C`.
**Expected:** Console output names `ReplicationSender.ChannelCapacity` and `ReplicationSender.ReconnectDelay` for ReplicaB and ReplicaC, and the process exits promptly on `Ctrl+C` with no hang on a reconnect-in-progress.
**Why human:** Requires an interactive terminal and observing live process shutdown behavior. This item is unchanged from the prior verification cycle — neither 04-04-PLAN.md nor 04-05-PLAN.md touched `Program.cs`, and no plan performed this check. It remains outstanding.

### Gaps Summary

Both blocking defects from the prior verification cycle are now closed, verified directly against the live source (not merely trusted from SUMMARY claims):

1. **CR-01 (closed)** — `ReplicationSender.RunConnectionLoopAsync` now catches `ProtocolException` and treats it as an ordinary per-attempt connection fault (`attemptFailed = true`), restoring D-28's "retried forever, no terminal permanently-down state" guarantee. Verified by reading the catch chain directly and by a new regression fact (`ReplicationProtocolFaultTests`) that drives a real malformed frame through a live sender and proves recovery; the plan's SUMMARY documents a genuine red-state failure when the fix is reverted.
2. **CR-02 (closed)** — `NodeServer.HandleConnectionAsync`'s inline fast-path routing condition now excludes `Op.Hello`, so a Hello with any `Seq` is routed through the pipelined dispatch and its real reply is delivered rather than discarded. Verified by reading the routing condition directly and by a new regression fact (`NodeServerTests.Hello_WithNonzeroSeqOnReplicaOverRawSocket_StillRepliesInsteadOfHanging`) that sends a nonzero-`Seq` Hello and asserts a real reply; the plan's SUMMARY documents a genuine red-state failure (hang on the deadlock guard) when the fix is reverted.

No regressions found: all 10 previously-VERIFIED truths were re-checked and remain true, the full test suite is green at 57/57 (55 pre-existing + 2 new regression facts, matching both SUMMARYs' claims), and `dotnet build -warnaserror` exits clean.

One item prevents an unqualified `passed` status: a single human-verification item (interactive bootstrap/Ctrl+C check) was carried forward from the original verification and was not performed by either gap-closure plan, since neither touched `Program.cs`. This is not a code defect — it is an observational check that cannot be verified programmatically and has simply never been run. Per the decision tree (Step 9), any outstanding human-verification item forces `status: human_needed` even though all 12/12 must-haves are otherwise verified and both prior blockers are closed.

Four non-blocking WARNING/INFO findings from the original code review (WR-01 TcpClient leak on failed handshake, WR-02 silent exception swallowing in NodeServer's inline/pipelined paths, WR-03 thread-visibility inconsistency on two fields, IN-01 duplicated magic number) remain unfixed, exactly as both gap-closure plans explicitly scoped them out. None block the phase goal.

---

_Verified: 2026-12-14_
_Verifier: Claude (gsd-verifier)_
