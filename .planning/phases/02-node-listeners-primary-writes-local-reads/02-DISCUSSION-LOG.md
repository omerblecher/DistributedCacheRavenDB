# Phase 2: Node Listeners — Primary Writes & Local Reads - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-12-13
**Phase:** 2-Node Listeners — Primary Writes & Local Reads
**Areas discussed:** Replica write rejection, Connection concurrency model, CacheClient scope now, Node addressing & bootstrap

---

## Replica write rejection

| Option | Description | Selected |
|--------|-------------|----------|
| Error response, connection stays open | Replica returns `CacheResponse(Status=Error, ...)` with the same `RequestId`, then keeps the connection open. | ✓ |
| Error response, then close connection | Replica returns the Error response and then closes the socket. | |
| Reject at a different layer | Something other than a `CacheResponse(Error)` — e.g. a dedicated status or redirect info. | |

**User's choice:** Error response, connection stays open.

**Follow-up:** Generic `Error` status vs. a new dedicated status for "wrong node":

| Option | Description | Selected |
|--------|-------------|----------|
| Generic Error + message | Reuse `ResponseStatus.Error` with a human-readable error string. | |
| New NotPrimary status | Add a dedicated `ResponseStatus.NotPrimary` value distinct from generic `Error`. | ✓ |

**User's choice:** New `NotPrimary` status.

---

## Connection concurrency model

| Option | Description | Selected |
|--------|-------------|----------|
| One at a time per connection | Sequential read-process-write loop per connection. | |
| Concurrent pipelining now | Read loop dispatches each request to a concurrent task; separate writer drains responses. | ✓ |

**User's choice:** Concurrent pipelining now.

**Follow-up 1 — response ordering:**

| Option | Description | Selected |
|--------|-------------|----------|
| Out of order, by RequestId | Responses written as each task completes; client matches by `RequestId`. | ✓ |
| In order (in-order completion) | Responses written back in request-arrival order. | |

**User's choice:** Out of order, by RequestId.

**Follow-up 2 — dispatch bound:**

| Option | Description | Selected |
|--------|-------------|----------|
| Unbounded per connection | No cap on in-flight request tasks per connection. | ✓ |
| Bounded concurrency | Cap in-flight requests via a semaphore/bounded channel. | |

**User's choice:** Unbounded per connection.

**Notes:** The single-writer-per-socket mechanism that makes out-of-order writes safe (e.g. a `Channel<CacheResponse>` per connection drained by one writer task) was left to Claude's discretion — implementation detail, not user vision.

---

## CacheClient scope now

| Option | Description | Selected |
|--------|-------------|----------|
| Build CacheClient now | Real `CacheClient` (Connect/Set/Del/Get) built in Phase 2, extended by Phase 5. | ✓ |
| Raw TcpClient in tests for now | Phase 2 tests use TcpClient/MessageFraming directly; CacheClient built in Phase 5. | |

**User's choice:** Build CacheClient now.

**Follow-up — client concurrency:**

| Option | Description | Selected |
|--------|-------------|----------|
| Synchronous, one at a time | CacheClient awaits each call fully before the next. | |
| Concurrent-capable client | Background reader loop matches responses to pending requests by RequestId; multiple calls in flight. | ✓ |

**User's choice:** Concurrent-capable client.

---

## Node addressing & bootstrap

| Option | Description | Selected |
|--------|-------------|----------|
| Fixed, known ports | Hardcoded loopback ports per role, defined as constants. | ✓ |
| Ephemeral ports + shared fixture | OS-assigned ports captured and wired via a test fixture. | |

**User's choice:** Fixed, known ports.

**Follow-up — test isolation given fixed ports:**

| Option | Description | Selected |
|--------|-------------|----------|
| Disable test parallelization | Run socket/integration tests sequentially via xUnit collection settings. | ✓ |
| One shared cluster fixture for all tests | A single fixture starts the cluster once, reused by every test. | |

**User's choice:** Disable test parallelization.

---

## Claude's Discretion

- Single-writer-per-socket mechanism for out-of-order response writes (Connection concurrency model).
- Whether Primary/Replica roles are one `NodeServer` type parameterized by role, or distinct classes.
- Exact port constant values beyond "fixed and known."
- Listener/connection shutdown and dispose ordering.

## Deferred Ideas

None — discussion stayed within phase scope.
