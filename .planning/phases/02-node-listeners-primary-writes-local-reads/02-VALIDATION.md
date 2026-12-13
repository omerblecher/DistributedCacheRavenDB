---
phase: 2
slug: node-listeners-primary-writes-local-reads
status: approved
nyquist_compliant: true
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
| 02-01-03 | 01 | 1 | PRIM-01/PRIM-02 | T-02-01 | Raw-socket ack proof — `NodeServer` accepts, routes, acks with assigned seq | integration | `dotnet test --filter FullyQualifiedName~NodeServerTests` | ❌ W0 | ⬜ pending |
| 02-02-03 | 02 | 2 | PRIM-01 | T-02-02 | `CacheClient` SET/DEL round-trip: ack carries assigned seq before any replica is contacted | integration | `dotnet test --filter FullyQualifiedName~PrimaryWriteTests` | ❌ W0 | ⬜ pending |
| 02-03-01 | 03 | 3 | PRIM-02 | T-02-03 | GET on Primary + both Replicas returns from each node's own local store, not proxied | integration | `dotnet test --filter "FullyQualifiedName~LocalReadTests\|FullyQualifiedName~ReplicaLocalReadTests"` | ❌ W0 | ⬜ pending |
| 02-03-02 | 03 | 3 | D-13/D-14 | T-02-03 | Replica rejects SET/DEL with `NotPrimary`, keeps connection open | integration | `dotnet test --filter FullyQualifiedName~ReplicaRejectsWritesTests` | ❌ W0 | ⬜ pending |
| 02-03-03 | 03 | 3 | D-15/D-16 | T-02-03 | Pipelined requests on one connection complete out of order, matched by RequestId, via deterministic `BeforeHandle` test seam (not Task.Delay) | integration | `dotnet test --filter FullyQualifiedName~PipeliningTests` | ❌ W0 | ⬜ pending |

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

- [x] All tasks have `<automated>` verify or Wave 0 dependencies
- [x] Sampling continuity: no 3 consecutive tasks without automated verify
- [x] Wave 0 covers all MISSING references
- [x] No watch-mode flags
- [x] Feedback latency < 15s
- [x] `nyquist_compliant: true` set in frontmatter

**Approval:** approved 2026-12-13 (gsd-plan-checker VERIFICATION PASSED, no blockers)
