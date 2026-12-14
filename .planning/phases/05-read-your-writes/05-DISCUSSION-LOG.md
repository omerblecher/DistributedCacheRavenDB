# Phase 5: Read-Your-Writes - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-12-14
**Phase:** 5-Read-Your-Writes
**Areas discussed:** Read-token tracking semantics, Bounded-wait timeout, Degraded-replica test scenario, NotCaughtUp failure surface

---

## Read-token tracking semantics

| Option | Description | Selected |
|--------|-------------|----------|
| Ratchet to max | Interlocked max-update: LastWrittenSeq only ever moves up, regardless of ack arrival order | ✓ |
| Simple overwrite | Store whatever seq the most recent Set/Del ack returned | |

**User's choice:** Ratchet to max (Recommended)
**Notes:** Costs nothing extra over a plain overwrite; protects against out-of-order acks if a client instance is ever shared concurrently.

| Option | Description | Selected |
|--------|-------------|----------|
| Yes | DEL is a write like SET — advances the read-token the same way | ✓ |
| No, SET only | Only SET advances the token | |

**User's choice:** Yes (Recommended)
**Notes:** A client that deletes a key and immediately GETs it should see its own delete reflected.

---

## Bounded-wait timeout

| Option | Description | Selected |
|--------|-------------|----------|
| Fixed named constant | One named constant, same pattern as ChannelCapacity/ReconnectDelay | ✓ |
| Configurable per-call | GetAsync accepts an optional timeout override | |

**User's choice:** Fixed named constant (Recommended)

| Option | Description | Selected |
|--------|-------------|----------|
| ~1 second | Long enough for normal replication, short enough for fast tests | ✓ |
| ~2-5 seconds | More safety margin, slower timeout-path tests | |

**User's choice:** ~1 second (Recommended)

---

## Degraded-replica test scenario

| Option | Description | Selected |
|--------|-------------|----------|
| Both | One fact with severed connection (Phase 4 infra), one fact with fully-stopped NodeServer | ✓ |
| Severed connection only | Reuse Phase 4's existing disconnect mechanism only | |
| Fully stopped only | StopAsync the Replica's NodeServer only | |

**User's choice:** Both (Recommended)
**Notes:** "Stopped or disconnected entirely" in the roadmap reads as covering both; they exercise genuinely different code paths (socket error vs. nothing listening at all).

---

## NotCaughtUp failure surface

| Option | Description | Selected |
|--------|-------------|----------|
| CacheResponse{Status=NotCaughtUp} | Consistent with existing NotFound/NotPrimary precedent — caller checks .Status | ✓ |
| Typed exception | CacheClient throws a dedicated timeout exception | |

**User's choice:** CacheResponse{Status=NotCaughtUp} (Recommended)
**Notes:** ResponseStatus.NotCaughtUp already exists in the enum for exactly this case.

---

## Claude's Discretion

- Exact name of the bounded-wait timeout constant and which type it lives on (`NodeServer` is the natural home).
- Exact timeout duration within "about 1 second."
- How `NodeServer.Handle`'s `Get` branch becomes awaitable without breaking existing pipelining/ordering guarantees.
- Mechanism for restarting a fully-stopped Replica in the test fixture if reused by later tests.
- Exact `CancellationToken`/timeout composition for the bounded wait.

## Deferred Ideas

None — discussion stayed within phase scope. `CACHE-V2-02` (configurable per-request consistency level) remains deferred to v2, unchanged by this discussion.
