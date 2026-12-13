---
phase: 3
slug: replication-backpressure
status: approved
nyquist_compliant: true
wave_0_complete: false
created: 2026-12-13
updated: 2026-12-13
---

# Phase 3 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | xUnit 2.5.3, Microsoft.NET.Test.Sdk 17.8.0 |
| **Config file** | none — defaults apply |
| **Quick run command** | `dotnet test --filter "Category!=Stress"` |
| **Full suite command** | `dotnet test` |
| **Estimated runtime** | ~30 seconds |

---

## Sampling Rate

- **After every task commit:** Run `dotnet test --filter "Category!=Stress"`
- **After every plan wave:** Run `dotnet test` (full suite, including `[Collection("NodeCluster")]`-serialized socket tests — D-21 applies)
- **Before `/gsd:verify-work`:** Full suite must be green, run twice consecutively (fixed-port release check)
- **Max feedback latency:** 30 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Threat Ref | Secure Behavior | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|------------|-----------------|-----------|-------------------|-------------|--------|
| 03-01-01 | 01 | 1 | REPL-01 | T-03-SC (n/a, no installs) | Both Phase 3 test files scaffolded and discoverable by their filter names | scaffold | `dotnet test --filter FullyQualifiedName~ReplicationTests` / `~ReplicationBackpressureTests` | ❌ created by this task | ⬜ pending |
| 03-01-02 | 01 | 1 | REPL-01 | T-03-02, T-03-03 | Op-log append precedes the `LastAppliedSeq` advance; `_applyLocalLock` stays I/O-free; no op can be silently skipped | regression | `dotnet build && dotnet test --filter "Category!=Stress"` | ✅ existing suite | ⬜ pending |
| 03-01-03 | 01 | 1 | REPL-01 | T-03-03 | Ordered catch-up, wake-on-append, independent cursors, `ApplyReplicated`-driven applied-seq signalling | unit | `dotnet test --filter FullyQualifiedName~KeyValueStoreTests` | ✅ existing file, extended | ⬜ pending |
| 03-02-01 | 02 | 1 | REPL-01, REPL-03 | T-03-04 (accept), T-03-05 (mitigate), T-03-06 | `Seq > 0` routes to `ApplyReplicated` inside the `!_isPrimary` guard; no response enqueued for a replicated apply | regression | `dotnet build && dotnet test --filter "Category!=Stress"` | ✅ existing suite | ⬜ pending |
| 03-02-02 | 02 | 1 | REPL-01, REPL-03 | T-03-05, T-03-06 | Replica applies the Primary-assigned seq, sends no response frame, still returns `NotPrimary` for `Seq == 0`, Primary ignores a caller-supplied seq | integration (raw socket) | `dotnet test --filter FullyQualifiedName~NodeServerTests` | ✅ existing file, extended | ⬜ pending |
| 03-03-01 | 03 | 2 | REPL-01, REPL-02, REPL-03 | T-03-07, T-03-08, T-03-09, T-03-10, T-03-11 (accept) | Bounded 256 `Wait` channel, one producer + one socket writer per replica, no reconnect loop, bounded teardown | regression | `dotnet build && dotnet test --filter "Category!=Stress"` | ✅ existing suite | ⬜ pending |
| 03-03-02 | 03 | 2 | REPL-01 | T-03-10 | Both senders dialled after all listeners bind; both disposed before listeners stop | regression | `dotnet build && dotnet test --filter "Category!=Stress"` | ✅ existing suite | ⬜ pending |
| 03-04-01 | 04 | 3 | REPL-01 | T-03-12, T-03-13 | Fixture wiring mirrors `Program.cs`; ports released across two consecutive full runs | integration (regression) | `dotnet test` | ✅ full suite | ⬜ pending |
| 03-04-02 | 04 | 3 | REPL-01 | T-03-14 (accept, inherited) | SET and DEL converge on both replicas with the Primary-assigned seq, over one never-faulted persistent connection each | integration | `dotnet test --filter FullyQualifiedName~ReplicationTests` | ❌ Wave 0 (03-01-01) | ⬜ pending |
| 03-05-01 | 05 | 4 | REPL-02 | T-03-16, T-03-17, T-03-18 | Paused replica blocks nothing: all acks complete with increasing seq, other replica converges, local GETs correct | integration (deterministic gate, no sleep) | `dotnet test --filter FullyQualifiedName~ReplicationBackpressureTests` | ❌ Wave 0 (03-01-01) | ⬜ pending |
| 03-05-02 | 05 | 4 | REPL-03 | T-03-15, T-03-17, T-03-18 | Channel sits exactly at `ReplicationSender.ChannelCapacity` under 200 further writes and never exceeds it; exactly one task blocked | integration | `dotnet test --filter FullyQualifiedName~ReplicationBackpressureTests` | ❌ Wave 0 (03-01-01) | ⬜ pending |
| 03-05-03 | 05 | 4 | REPL-03 | T-03-15, T-03-17 | A genuinely stopped replica produces the same observable state as a fully backpressured one; Primary and healthy replica unaffected | integration | `dotnet test --filter FullyQualifiedName~ReplicationDisconnectedReplicaTests` | ❌ created by this task | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

Satisfied by **task 03-01-01** (plan `03-01-PLAN.md`, wave 1, executed first):

- [ ] `tests/DistributedCache.Tests/ReplicationTests.cs` — scaffold for REPL-01 (`SetThenDel_OnPrimary_EventuallyAppliesOnBothReplicas`)
- [ ] `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` — scaffolds for REPL-02/REPL-03 (`OneReplicaSenderPaused_PrimaryAckAndOtherReplicaAndLocalReadsAreUnaffected`, `OneReplicaSenderPausedUnderSustainedWrites_ChannelStaysAtNamedCapacity`)
- [ ] Both files carry `[Collection("NodeCluster")]` per D-21, reusing `NodeClusterFixture`/`NodeClusterCollection` as-is
- [ ] Scaffold bodies are passing asserts with `// TODO(03-04)` / `// TODO(03-05)` markers, **not** `[Fact(Skip = ...)]` — a skipped fact makes the sampling filter report zero executed tests and hides a broken filter

The `BeforeSend` deterministic gate hook is delivered by task 03-03-01 (on `ReplicationSender`, mirroring
`NodeServer.BeforeHandle`), and the `NodeClusterFixture` extension exposing `SenderToB`/`SenderToC` is
delivered by task 03-04-01.

A third test file, `tests/DistributedCache.Tests/ReplicationDisconnectedReplicaTests.cs`, is added by
task 03-05-03. It is a deliberate addition beyond this document's original two-file plan: it needs its
own `IClassFixture` instance because it permanently stops a replica's listener, and xUnit does not
guarantee fact ordering within a class.

*No framework install needed — xUnit already present from Phase 1/2. Phase 3 adds zero `PackageReference` entries.*

---

## Manual-Only Verifications

*All phase behaviors have automated verification — REPL-01/02/03 are all exercised via deterministic socket/channel tests, no timing-based or manual-only checks required.*

---

## Validation Sign-Off

- [x] All tasks have `<automated>` verify or Wave 0 dependencies
- [x] Sampling continuity: no 3 consecutive tasks without automated verify
- [x] Wave 0 covers all MISSING references (ReplicationTests.cs, ReplicationBackpressureTests.cs)
- [x] No watch-mode flags
- [x] Feedback latency < 30s
- [x] `nyquist_compliant: true` set in frontmatter

**Approval:** approved 2026-12-13 (updated to match the 5-plan breakdown produced by `/gsd:plan-phase 3`)
