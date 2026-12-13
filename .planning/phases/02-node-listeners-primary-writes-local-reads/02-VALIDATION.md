---
phase: 2
slug: node-listeners-primary-writes-local-reads
status: draft
nyquist_compliant: false
wave_0_complete: false
created: 2026-12-13
---

# Phase 2 — Validation Strategy

> Per-phase validation contract for feedback sampling during execution.

---

## Test Infrastructure

| Property | Value |
|----------|-------|
| **Framework** | xUnit 2.5.3 (`xunit` + `xunit.runner.visualstudio`, already referenced in `tests/DistributedCache.Tests/DistributedCache.Tests.csproj`) |
| **Config file** | none — default `dotnet test` / VSTest pipeline, no `xunit.runner.json` present |
| **Quick run command** | `dotnet test tests/DistributedCache.Tests/DistributedCache.Tests.csproj --filter "FullyQualifiedName~<NewTestClass>"` |
| **Full suite command** | `dotnet test` |
| **Estimated runtime** | ~10 seconds (loopback sockets, no external I/O) |

---

## Sampling Rate

- **After every task commit:** Run `dotnet test --filter "FullyQualifiedName~<NewTestClass>"` scoped to the test class just written
- **After every plan wave:** Run `dotnet test` (full suite — Phase 1 tests + this phase's new socket tests, all serialized per D-21)
- **Before `/gsd:verify-work`:** Full suite must be green
- **Max feedback latency:** 15 seconds

---

## Per-Task Verification Map

| Task ID | Plan | Wave | Requirement | Threat Ref | Secure Behavior | Test Type | Automated Command | File Exists | Status |
|---------|------|------|-------------|------------|-----------------|-----------|-------------------|-------------|--------|
| 02-01-xx | 01 | 0 | PRIM-01 | — | Primary applies SET/DEL locally and acks with assigned seq before any replica is contacted | integration | `dotnet test --filter FullyQualifiedName~PrimaryWriteTests` | ❌ W0 | ⬜ pending |
| 02-01-xx | 01 | 0 | PRIM-01 | — | Primary ack returns correctly even though no replica code exists this phase | integration | `dotnet test --filter FullyQualifiedName~PrimaryWriteTests` | ❌ W0 | ⬜ pending |
| 02-02-xx | 02 | 0 | PRIM-02 | — | GET on Primary returns most recent local value, no replica dependency | integration | `dotnet test --filter FullyQualifiedName~LocalReadTests` | ❌ W0 | ⬜ pending |
| 02-02-xx | 02 | 0 | PRIM-02 | — | GET on a Replica listener returns from that Replica's own pre-seeded store, not proxied through Primary | integration | `dotnet test --filter FullyQualifiedName~ReplicaLocalReadTests` | ❌ W0 | ⬜ pending |
| 02-03-xx | 03 | 0 | D-13/D-14 | — | Replica rejects SET/DEL with `NotPrimary`, keeps connection open | integration | `dotnet test --filter FullyQualifiedName~ReplicaRejectsWritesTests` | ❌ W0 | ⬜ pending |
| 02-04-xx | 04 | 0 | D-15/D-16 | — | Pipelined requests on one connection complete out of order, matched by RequestId, via deterministic test hook (not Task.Delay) | integration | `dotnet test --filter FullyQualifiedName~PipeliningTests` | ❌ W0 | ⬜ pending |

*Status: ⬜ pending · ✅ green · ❌ red · ⚠️ flaky*

---

## Wave 0 Requirements

- [ ] `tests/DistributedCache.Tests/NodeClusterFixture.cs` — starts/stops the 3-node cluster (`NodeServer` × 3 on fixed ports), exposes connected `CacheClient`s to tests; needs a working `StopAsync` so sequential test classes don't collide on ports (Open Question 1 from RESEARCH.md)
- [ ] `tests/DistributedCache.Tests/NodeClusterCollection.cs` — `[CollectionDefinition("NodeCluster", DisableParallelization = true)]` marker (D-21)
- [ ] `src/DistributedCache/Networking/NodeServer.cs`, `NodePorts.cs`, `CacheClient.cs` — do not yet exist; this phase's entire implementation surface
- [ ] A deterministic test-only ordering seam (e.g. a settable `BeforeHandle` hook on `NodeServer`) to prove D-15/D-16's out-of-order pipelining without `Task.Delay`-based sleeps (Pitfall 5 / Assumption A1 in RESEARCH.md)

Framework install: none — xUnit already present from Phase 1's test project scaffold.

---

## Manual-Only Verifications

*None — all phase behaviors (PRIM-01, PRIM-02, D-13/D-14, D-15/D-16) have automated verification via real loopback socket integration tests.*

---

## Validation Sign-Off

- [ ] All tasks have `<automated>` verify or Wave 0 dependencies
- [ ] Sampling continuity: no 3 consecutive tasks without automated verify
- [ ] Wave 0 covers all MISSING references
- [ ] No watch-mode flags
- [ ] Feedback latency < 15s
- [ ] `nyquist_compliant: true` set in frontmatter

**Approval:** pending
