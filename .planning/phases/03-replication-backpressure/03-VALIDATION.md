---
phase: 3
slug: replication-backpressure
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-12-13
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
- **Before `/gsd:verify-work`:** Full suite must be green
- **Max feedback latency:** 30 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Threat Ref | Secure Behavior | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|------------|-----------------|-----------|-------------------|-------------|--------|
| 03-01-01 | 01 | 0 | REPL-01 | — | New test file scaffolded for replication convergence | unit/stub | `dotnet test --filter FullyQualifiedName~ReplicationTests` | ❌ Wave 0 — new file needed | ⬜ pending |
| 03-01-02 | 01 | 1 | REPL-01 | — | Both Replicas eventually apply a Primary SET/DEL over their own persistent connection | integration | `dotnet test --filter FullyQualifiedName~ReplicationTests` | ❌ Wave 0 — new file needed | ⬜ pending |
| 03-02-01 | 02 | 0 | REPL-02, REPL-03 | T-A1 (Seq>0 routing, accepted simplification) | New test file scaffolded for backpressure, with deterministic `BeforeSend` gate | unit/stub | `dotnet test --filter FullyQualifiedName~ReplicationBackpressureTests` | ❌ Wave 0 — new file needed | ⬜ pending |
| 03-02-02 | 02 | 1 | REPL-02 | — | Filling one replica's channel (via `BeforeSend` gate) doesn't block the Primary's ack, the other replica's delivery, or local GETs | integration (deterministic gate, no sleep) | `dotnet test --filter FullyQualifiedName~ReplicationBackpressureTests` | ❌ Wave 0 — new file needed | ⬜ pending |
| 03-02-03 | 02 | 1 | REPL-03 | T-A2 (unbounded ack buildup, mitigated by design) | A disconnected/backpressured replica's channel stays at its fixed capacity (256) — asserted via `IsChannelFull`/`Count`, not memory profiling | integration | `dotnet test --filter FullyQualifiedName~ReplicationBackpressureTests` | ❌ Wave 0 — new file needed | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `tests/DistributedCache.Tests/ReplicationTests.cs` — stubs for REPL-01 (happy-path convergence after a SET/DEL)
- [ ] `tests/DistributedCache.Tests/ReplicationBackpressureTests.cs` — stubs for REPL-02/REPL-03, including the `BeforeSend` deterministic gate hook (mirrors existing `NodeServer.BeforeHandle`/`DribbleStream` conventions)
- [ ] Both new test files carry `[Collection("NodeCluster")]` per D-21, reusing `NodeClusterFixture`/`NodeClusterCollection` as-is
- [ ] `NodeClusterFixture` extension (if needed) to expose each Primary's `ReplicationSender`s so tests can reach `IsChannelFull`/lag without duplicating `Program.cs`'s bootstrap wiring

*No framework install needed — xUnit already present from Phase 1/2.*

---

## Manual-Only Verifications

*All phase behaviors have automated verification — REPL-01/02/03 are all exercised via deterministic socket/channel tests, no timing-based or manual-only checks required.*

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references (ReplicationTests.cs, ReplicationBackpressureTests.cs)
- [ ] No watch-mode flags
- [ ] Feedback latency < 30s
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
