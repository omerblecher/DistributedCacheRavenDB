# Phase 4: Convergence & Reconnect - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-12-14
**Phase:** 4-Convergence & Reconnect
**Areas discussed:** Reconnect trigger & cadence, What "disconnect" means for tests, Reconnect observability

---

## Reconnect trigger & cadence

| Option | Description | Selected |
|--------|-------------|----------|
| Retry forever (fixed delay) | Matches CLAUDE.md's "a loop with a short delay" pattern; no "permanently given up" state to track. | ✓ |
| Bounded attempts, then give up | Settles into a terminal "permanently down" state after N retries; more realistic for a long-lived system, extra surface for a take-home. | |

**User's choice:** Retry forever (fixed delay)
**Notes:** None.

| Option | Description | Selected |
|--------|-------------|----------|
| Fixed short delay (e.g. 500ms–1s) | Simplest — one named constant, flat interval forever. | |
| Fixed delay with a cap on log noise | Same flat interval, but logs/observes only on transitions or every Nth attempt. | ✓ |

**User's choice:** Fixed delay with a cap on log noise
**Notes:** None.

---

## What "disconnect" means for tests

| Option | Description | Selected |
|--------|-------------|----------|
| Sever the TCP connection only | Replica's NodeServer and KeyValueStore keep running; LastAppliedSeq persists across the outage, so reconnect proves a real catch-up. | ✓ |
| Stop and restart the Replica's NodeServer | Closer to a real process restart; if the store also resets, reconnect degenerates into "replay everything from seq 0" — already the existing default behavior. | |

**User's choice:** Sever the TCP connection only
**Notes:** Matches success criterion 3 ("reconnecting after many writes catches up fully with no gaps") and is what makes the Hello{lastAppliedSeq} handshake actually exercise a nonzero cursor.

| Option | Description | Selected |
|--------|-------------|----------|
| Close the replica-side socket | Test closes the Replica NodeServer's accepted TcpClient for that specific replication connection; Primary's sender hits a real IOException — organic failure path, no new test-only API on ReplicationSender. | ✓ |
| Add a test-only trigger on ReplicationSender | New test seam (mirrors BeforeSend/BeforeHandle) that forces the sender's socket closed on command. | |

**User's choice:** Close the replica-side socket
**Notes:** None.

---

## Reconnect observability

| Option | Description | Selected |
|--------|-------------|----------|
| Add a reconnect-attempt counter/flag | New field alongside the existing D-27 surface so tests can assert "actively retrying" and DESIGN.md can describe the loop concretely. | ✓ |
| Reuse IsConnectionFaulted as-is | No new fields — keep the existing boolean, flipping back to false once reconnected. | |

**User's choice:** Add a reconnect-attempt counter/flag
**Notes:** None.

| Option | Description | Selected |
|--------|-------------|----------|
| Yes — clear it on successful reconnect | IsConnectionFaulted becomes a live "currently down" signal: true while disconnected/retrying, false again once healthy. | ✓ |
| Keep it sticky; add a separate transient flag | IsConnectionFaulted keeps Phase 3's "has ever faulted" meaning; a new field (e.g. IsReconnecting) tracks live retry state separately. | |

**User's choice:** Yes — clear it on successful reconnect
**Notes:** None.

---

## Claude's Discretion

- Hello handshake wire mechanics: Primary sends an additive `Op.Hello` request on (re)connect; Replica responds with its own `LastAppliedSeq` via the existing `CacheRequest`/`CacheResponse` schema (no new message type, no reversal of which side dials out).
- Exact name/shape of the new reconnect-attempt observability field (counter, bool, or both).
- How a test identifies "the one accepted connection belonging to this ReplicationSender" on the Replica's NodeServer side.
- Whether reconnect rebuilds a fresh ReplicationSender/channel/producer/sender-task triple per attempt vs. reusing the existing instance's fields.
- Exact fixed retry-delay constant value.

## Deferred Ideas

None — discussion stayed within phase scope.
