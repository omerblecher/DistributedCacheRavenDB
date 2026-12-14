---
phase: 04-convergence-reconnect
verified: 2026-12-14T00:00:00Z
status: gaps_found
score: 10/12 must-haves verified
overrides_applied: 0
gaps:
  - truth: "Any NodeServer, Primary or Replica, answers Op.Hello with ResponseStatus.Ok + its own LastAppliedSeq + the caller's RequestId (CONV-01's documented contract -- 'unlike a replicated Set/Del, Hello always produces a reply rather than null')"
    status: failed
    reason: >
      NodeServer.HandleConnectionAsync's inline fast-path routing condition
      (`!_isPrimary && request.Op != Op.Get && request.Seq > 0`) also matches an
      Op.Hello request carrying a nonzero Seq. That branch unconditionally discards
      whatever Handle() returns on the hardcoded assumption that Handle always
      returns null for Seq > 0 -- true for Set/Del, false for Hello, which Handle's
      own doc comment states always produces a non-null reply. A Hello with Seq > 0
      is therefore computed but never written back to the caller, which hangs
      forever waiting on a reply that will never arrive. Reachable by any raw-socket
      peer under this project's own documented no-authentication threat model
      (T-03-04), and already identified as CR-02 in the committed code review
      (04-REVIEW.md) that has not been remediated.
    artifacts:
      - path: "src/DistributedCache/Networking/NodeServer.cs"
        issue: "Line 203: `if (!_isPrimary && request.Op != Op.Get && request.Seq > 0)` does not exclude Op.Hello, so a Hello with Seq > 0 is routed into the inline branch and its real response is discarded instead of being enqueued."
    missing:
      - "Exclude Op.Hello from the inline fast-path condition (e.g. `request.Op != Op.Get && request.Op != Op.Hello && request.Seq > 0`), or make the inline branch check Handle's result and enqueue it when non-null instead of assuming null unconditionally."
  - truth: "A faulted replication connection is retried forever on a fixed short delay, with no bounded attempt count and no terminal permanently-down state (D-28)"
    status: failed
    reason: >
      RunConnectionLoopAsync's per-attempt catch chain only catches
      OperationCanceledException, EndOfStreamException, IOException,
      SocketException, and ObjectDisposedException. MessageFraming.ReadMessageAsync/
      WriteMessageAsync throw ProtocolException (a direct Exception subtype, not an
      IOException subtype) for a malformed/corrupt length prefix, a JSON payload that
      fails to deserialize, or an outgoing payload over MaxFrameBytes (4 MiB) -- all
      reachable during SendHelloAsync's handshake read or RunSenderAsync's replicated
      write. Because ProtocolException matches none of the five catch clauses, it
      propagates out of RunConnectionLoopAsync uncaught, permanently terminating
      _supervisorTask. No further reconnect attempts are ever made for that replica,
      IsConnectionFaulted is never set, and nothing observes or logs the failure
      (DisposeAsync's own best-effort Task.WhenAny swallows the eventual
      _supervisorTask fault silently). This directly contradicts the phase's own
      stated D-28 guarantee and the class-level doc comment's "no terminal
      permanently-down state" claim. Already identified as CR-01 in the committed
      code review (04-REVIEW.md) that has not been remediated.
    artifacts:
      - path: "src/DistributedCache/Networking/ReplicationSender.cs"
        issue: "Lines 336-357: the fault-classification catch chain has no `catch (ProtocolException)` clause, so a malformed/oversized frame kills the retry-forever supervisor permanently and silently instead of being treated as a per-attempt connection fault."
    missing:
      - "Add `catch (ProtocolException) { attemptFailed = true; }` to the catch chain in RunConnectionLoopAsync so a malformed/oversized frame is retried like any other connection fault, per the review's suggested fix."
deferred: []
human_verification:
  - test: "Run `dotnet run --project src/DistributedCache`, confirm the bootstrap prints both the channel capacity and the reconnect delay for each replica, then Ctrl+C and confirm the process exits cleanly without hanging on a reconnect-in-progress."
    expected: "Console output names both ReplicationSender.ChannelCapacity and ReplicationSender.ReconnectDelay for ReplicaB and ReplicaC, and the process exits promptly on Ctrl+C with no hang."
    why_human: "Requires an interactive terminal and observing process exit behavior; 04-03-SUMMARY.md explicitly states this human-check item (carried from the plan's <verification> block) was not performed by the executing agent."
---

# Phase 4: Convergence & Reconnect Verification Report

**Phase Goal:** A replica that falls behind or disconnects and later reconnects converges to the Primary's current state, safely tolerating redelivery of operations it already applied
**Verified:** 2026-12-14
**Status:** gaps_found
**Re-verification:** No — initial verification

## Goal Achievement

### Observable Truths

| # | Truth | Status | Evidence |
|---|-------|--------|----------|
| 1 | Any NodeServer answers `Op.Hello` with `Ok` + its own `LastAppliedSeq` + the caller's `RequestId`, always producing a reply (never silently dropped) | ✗ FAILED | `NodeServer.cs:203` routes a Hello with `Seq > 0` into the inline fast-path that discards `Handle()`'s return value, hanging the caller forever (CR-02, unfixed). The *shipped* path (ReplicationSender always sends Hello with `Seq: 0`) is unaffected and is proven by `NodeServerTests.Hello_OnReplicaOverRawSocket_RepliesWithThatNodesLastAppliedSeq`, but the documented contract ("Hello always produces a reply") does not hold in general. |
| 2 | Primary replays exactly the operations the replica missed, resuming from the replica's own Hello-reported cursor, not from 0 and not from a stale channel's leftover position | ✓ VERIFIED | `ReplicationSender.cs:237-268` (`SendHelloAsync`/`ConnectAndHandshakeAsync`, clamped cursor), `ReplicationReconnectTests.cs:70-143` proves per-key gapless catch-up and exact `LastAppliedSeq` equality after a real severance. |
| 3 | Replica's state matches Primary's current state after reconnect (exact convergence, not merely "close") | ✓ VERIFIED | `ReplicationReconnectTests.cs:142-143`: `Assert.Equal(lastSeq, ReplicaB.Store.LastAppliedSeq)` and `Assert.Equal(Primary.Store.LastAppliedSeq, ReplicaB.Store.LastAppliedSeq)`. |
| 4 | A faulted replication connection is retried forever on a fixed short delay, with no bounded attempt count and no terminal permanently-down state (D-28) | ✗ FAILED | `ReplicationSender.cs:336-357`'s catch chain omits `ProtocolException` (thrown by `MessageFraming` for malformed/oversized frames), so that exception escapes `RunConnectionLoopAsync` uncaught and kills `_supervisorTask` permanently and silently (CR-01, unfixed). Confirmed by reading the catch chain directly: `grep -c "ProtocolException" ReplicationSender.cs` returns 0. |
| 5 | `IsConnectionFaulted` is true while down/retrying and false again once reconnected (D-33) | ✓ VERIFIED | `ReplicationReconnectTests.cs:150`: `Assert.False(SenderToB.IsConnectionFaulted)` after reconnect; code at `ReplicationSender.cs:184,319`. |
| 6 | `ReconnectAttempts` is 0 for an undisturbed connection and >0 after a real reconnect (D-32) | ✓ VERIFIED | `ReplicationReconnectTests.cs:149,156`; `ReplicationTests.cs` asserts `ReconnectAttempts == 0` for the untouched sender. |
| 7 | `StartAsync` returns only after the first connect + Hello handshake completes (no caller sleep needed) | ✓ VERIFIED | `ReplicationSender.cs:216-224`: `StartAsync` awaits `ConnectAndHandshakeAsync` directly before returning. |
| 8 | `DisposeAsync` stops a reconnect-in-progress without hanging | ✓ VERIFIED (by code reading) | `ReplicationSender.cs:503-527`: cancels `_cts`, closes socket, bounded 2s drain of `_supervisorTask`. No dedicated test exercises mid-reconnect dispose, but the mechanism mirrors the already-tested per-attempt teardown. |
| 9 | Re-delivering an already-applied seq (`seq <= LastAppliedSeq`) is a safe no-op for SET and DEL alike, with no per-operation-type dedup logic | ✓ VERIFIED | `ReplicationRedeliveryTests.cs` injects a stale `Op.Set` and a stale `Op.Del` at the same already-applied seq over a raw socket; asserts value/seq/connection all unchanged; `KeyValueStore.ApplyReplicated`'s single `seq <= LastAppliedSeq` gate has no op-type branch. |
| 10 | Primary retains its in-memory replay log for the life of the process (no pruning); a replica reconnecting after many writes (more than the channel can hold) catches up fully with no gaps | ✓ VERIFIED | `ReplicationReconnectTests.cs:99-134`: `outageWriteCount = ChannelCapacity + 100`; every `gap-{i}` key asserted present with correct value after reconnect, not merely `LastAppliedSeq` advancing. |
| 11 | `ActiveClientsSnapshot` test seam lets a test sever exactly one accepted connection without stopping the listener or store (D-31) | ✓ VERIFIED | `NodeServer.cs:89-98` public property; `ReplicationReconnectTests.cs:91-97` captures and closes it. |
| 12 | No source or test comment still claims there is no reconnect path or that a faulted sender is permanently faulted | ✓ VERIFIED | `grep -rn "no reconnect path in this phase\|no reconnect loop\|exits permanently\|a replica first speaks first" src tests --include=*.cs` returns no matches. |

**Score:** 10/12 truths verified

### Required Artifacts

| Artifact | Expected | Status | Details |
|----------|----------|--------|---------|
| `src/DistributedCache/Protocol/Messages.cs` | `Op.Hello` appended last, documented | ✓ VERIFIED | Fourth/last enum member; `Set`/`Del`/`Get` ordinals unchanged; forward-reference sentence rewritten. |
| `src/DistributedCache/Networking/NodeServer.cs` | Hello branch in `Handle`, `ActiveClientsSnapshot` seam | ⚠️ VERIFIED w/ defect | Both artifacts exist and are wired, but the inline fast-path routing condition (line 203) has a reachable bug (CR-02) that silently drops a real Hello response for `Seq > 0`. |
| `tests/DistributedCache.Tests/NodeServerTests.cs` | Raw-socket Hello fact | ✓ VERIFIED | `Hello_OnReplicaOverRawSocket_RepliesWithThatNodesLastAppliedSeq` passes. |
| `src/DistributedCache/Networking/ReplicationSender.cs` | Retry-forever supervisor, Hello handshake, Hello-cursor replay, `ReconnectAttempts`, live `IsConnectionFaulted` | ⚠️ VERIFIED w/ defect | All described members exist (`RunConnectionLoopAsync`, `SendHelloAsync`, `ConnectAndHandshakeAsync`, `Math.Clamp`, `ReconnectAttempts`, `IsConnectionFaulted`) and are wired into `StartAsync`/`DisposeAsync`, but the fault-catalog catch chain is incomplete (CR-01: missing `ProtocolException`), which breaks the "retry forever, no terminal state" guarantee under a reachable condition. |
| `tests/DistributedCache.Tests/ReplicationReconnectTests.cs` | CONV-01/CONV-03 reconnect-and-replay proof | ✓ VERIFIED | `ActiveClientsSnapshot` used (D-31); 1 fact, 1 pass. |
| `tests/DistributedCache.Tests/ReplicationRedeliveryTests.cs` | CONV-02 re-delivery no-op proof (SET and DEL) | ✓ VERIFIED | Both `Op.Set` and `Op.Del` stale frames present; 1 fact, 1 pass. |
| `src/DistributedCache/Program.cs` | Bootstrap comment describing retry-forever lifecycle (D-28) | ✓ VERIFIED | `D-28`/`ReconnectDelay` present in comment and console output (lines 20-35). |

### Key Link Verification

| From | To | Via | Status | Details |
|------|-----|-----|--------|---------|
| `NodeServer.Handle` | `KeyValueStore.LastAppliedSeq` | Hello branch reads `_store.LastAppliedSeq` | ✓ WIRED | `NodeServer.cs:341`. |
| `NodeServer` | `tests/NodeServerTests.cs` | `ActiveClientsSnapshot` public test seam | ✓ WIRED | Used directly in both `NodeServerTests` and `ReplicationReconnectTests`. |
| `ReplicationSender` | `Messages.cs` | `Op.Hello` written on each (re)connect | ✓ WIRED | `SendHelloAsync` (line 239). |
| `ReplicationSender` | `KeyValueStore.FollowFromAsync` | Called with Hello-reported, clamped cursor (not hardcoded 0) | ✓ WIRED | `RunProducerAsync(connection.Cursor, ...)`, `Math.Clamp` at line 265. |
| `ReplicationSender` (self) | fault catalog → `ReconnectDelay` retry | Supervisor catches connection faults and retries | ⚠️ PARTIAL | Catches `IOException`/`SocketException`/`ObjectDisposedException`/`EndOfStreamException` and retries correctly, but `ProtocolException` is NOT in the catalog (CR-01) — a malformed/oversized frame bypasses this link entirely and kills the loop instead of triggering a retry. |
| `ReplicationReconnectTests` | `NodeServer.ActiveClientsSnapshot` | Closes exactly one accepted connection | ✓ WIRED | Verified by reading and by the passing test. |
| `ReplicationReconnectTests` | `ReplicationSender.ReconnectAttempts`/`IsConnectionFaulted` | Asserts lifecycle was exercised and recovered | ✓ WIRED | Lines 149-156. |
| `ReplicationRedeliveryTests` | `KeyValueStore.WaitForAppliedSeqAsync` | Deterministic no-sleep completion signal | ✓ WIRED | Lines 68, 95. |

### Requirements Coverage

| Requirement | Source Plan | Description | Status | Evidence |
|-------------|------------|-------------|--------|----------|
| CONV-01 | 04-01, 04-02, 04-03 | Hello handshake on reconnect; Primary replays missed operations so replica converges | ⚠️ PARTIALLY SATISFIED | Replay/convergence mechanism is fully proven over real sockets (Truths 2-3, 6-8, 11). The Hello *answerer's* documented contract is violated for a nonzero-Seq Hello (CR-02), and the retry-forever mechanism that makes repeated Hello handshakes possible has a hole for `ProtocolException` (CR-01). Both are unfixed, committed findings. |
| CONV-02 | 04-03 | Idempotent apply: re-delivery of an already-applied seq is a safe no-op, not per-op-type dedup | ✓ SATISFIED | `ReplicationRedeliveryTests` proves this for SET and DEL over a real socket; `KeyValueStore.ApplyReplicated`'s single gate has no op-type branch. |
| CONV-03 | 04-02, 04-03 | Primary retains in-memory replay log for life of process; replica catches up with no gaps | ⚠️ PARTIALLY SATISFIED | Gapless catch-up across more ops than the channel can hold is directly proven (Truth 10). However, CR-01 means the "retry forever, no terminal permanently-down state" half of this guarantee's mechanism is not actually true under a reachable condition (a malformed/oversized replicated frame permanently kills the supervisor, after which no further catch-up is possible for that replica). |

No orphaned requirements: REQUIREMENTS.md maps only CONV-01/02/03 to Phase 4, and all three are declared across the three plans' `requirements` frontmatter.

### Anti-Patterns Found

| File | Line | Pattern | Severity | Impact |
|------|------|---------|----------|--------|
| `src/DistributedCache/Networking/ReplicationSender.cs` | 336-357 | Incomplete exception catalog — `ProtocolException` not caught in the "retry forever" supervisor's fault chain | 🛑 Blocker | Kills the retry-forever supervisor permanently and silently on a malformed/oversized frame, contradicting D-28/CONV-01/CONV-03 (CR-01, from committed 04-REVIEW.md, unfixed). |
| `src/DistributedCache/Networking/NodeServer.cs` | 203 | Routing condition's fast-path also matches `Op.Hello` with nonzero `Seq`, discarding a real (non-null) response | 🛑 Blocker | A crafted or malformed Hello with `Seq > 0` hangs the caller forever with no error/log (CR-02, from committed 04-REVIEW.md, unfixed). Not triggered by the shipped `ReplicationSender` (which always sends `Seq: 0`), but violates `Handle`'s own documented contract and is reachable per this project's stated no-auth threat model. |
| `src/DistributedCache/Networking/ReplicationSender.cs` | 256-268 | `ConnectAndHandshakeAsync` leaks the `TcpClient` on a failed connect/handshake (no try/catch/dispose) | ⚠️ Warning | Leaks a socket handle per failed reconnect attempt; unbounded over a long real outage (WR-01, unfixed). |
| `src/DistributedCache/Networking/NodeServer.cs` | 229-234 | Inline replicated-apply path's `catch (Exception)` swallows with zero logging | ⚠️ Warning | A real `ApplyReplicated` failure would be completely invisible — no console output, nothing — the exact silent-gap failure mode CONV-03 exists to rule out, undetectable by any test (WR-02, unfixed). |
| `src/DistributedCache/Networking/ReplicationSender.cs` | 101-102, 311-312, 507, 524 | `_tcpClient`/`_stream` are plain fields written by the supervisor task and read cross-thread in `DisposeAsync` without `volatile`/`Interlocked` | ⚠️ Warning | Inconsistent with this file's own stated thread-safety discipline (applied to `_isConnectionFaulted` but not these two fields); low practical risk on x86/x64 today (WR-03, unfixed). |
| `src/DistributedCache/Networking/ReplicationSender.cs` | 390, 516 | `TimeSpan.FromSeconds(2)` teardown-drain timeout duplicated as a magic number, inconsistent with this file's own named-constant convention | ℹ️ Info | Cosmetic; does not affect correctness (IN-01, unfixed). |

No `TBD`/`FIXME`/`XXX` debt markers found in any file modified by this phase.

### Human Verification Required

### 1. Bootstrap announces tuning constants and shuts down cleanly

**Test:** Run `dotnet run --project src/DistributedCache`, confirm the bootstrap prints both the channel capacity and the reconnect delay for each replica, then press `Ctrl+C`.
**Expected:** Console output names `ReplicationSender.ChannelCapacity` and `ReplicationSender.ReconnectDelay` for ReplicaB and ReplicaC, and the process exits promptly on `Ctrl+C` with no hang on a reconnect-in-progress.
**Why human:** Requires an interactive terminal and observing live process shutdown behavior; 04-03-SUMMARY.md explicitly records this plan-deferred `<human-check>` item as not performed by the executing agent.

### Gaps Summary

Phase 4's reconnect/convergence *mechanism* is real, exercised over real sockets, and the three happy-path/no-forged-input scenarios the shipped tests target all pass (55/55 `dotnet test`, build green). However, a code review committed in this same phase (`04-REVIEW.md`, `85c34bd`) found two CRITICAL defects that directly undercut two of this phase's own stated guarantees, and neither has been fixed in the current code (verified by reading the live source, not by trusting the review's own claim):

1. **CR-01** — `ReplicationSender.RunConnectionLoopAsync`'s fault-catch chain does not catch `ProtocolException` (`MessageFraming`'s own exception type for malformed/oversized frames). A single malformed Hello response or oversized replicated write permanently and silently kills the "retries forever" supervisor — the opposite of D-28's "no terminal permanently-down state" promise that CONV-01/CONV-03 depend on.
2. **CR-02** — `NodeServer.HandleConnectionAsync`'s inline fast-path routing condition also matches an `Op.Hello` request with a nonzero `Seq`, discarding the real (non-null) Hello response instead of delivering it, hanging the caller forever with no error. This is reachable by any raw-socket peer under this project's own documented no-authentication threat model, and it violates `Handle`'s own doc comment ("unlike a replicated Set/Del, this always produces a reply").

Neither defect is exercised by the shipped tests (which only drive the happy path and the listener-down path), which is exactly why they survived to this verification. Both are concrete, fixable, single-method changes (the review proposes the fix for each) and do not require new tests beyond perhaps one additional fact each if the team wants regression coverage.

Three WARNING-level robustness gaps (TcpClient leak on failed handshake, silent exception swallowing in the inline apply path, inconsistent thread-safety discipline on `_tcpClient`/`_stream`) and one INFO-level duplication were also found by the same review and remain unfixed; none of these block the phase goal on their own.

---

_Verified: 2026-12-14_
_Verifier: Claude (gsd-verifier)_
