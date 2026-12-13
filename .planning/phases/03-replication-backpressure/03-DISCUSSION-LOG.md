# Phase 3: Replication & Backpressure - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-12-13
**Phase:** 3-Replication & Backpressure
**Areas discussed:** Reconnect scope boundary, Channel capacity & disconnected-replica semantics, Producer architecture feeding replica channels, Degraded-replica observability

---

## Reconnect scope boundary

**Question:** Should Phase 3 include any reconnect-after-drop logic for the Primary→Replica connections, or is a dropped connection purely Phase 4's problem?

| Option | Description | Selected |
|--------|-------------|----------|
| No reconnect in Phase 3 | Connect once at startup; Phase 4's CONV-01 handshake is the real reconnect mechanism | ✓ |
| Minimal reconnect loop now | Simple retry-with-delay loop, won't resync missed writes until Phase 4 | |
| You decide | Claude/researcher picks | |

**User's choice:** No reconnect in Phase 3.

**Question:** With no reconnect in Phase 3, what should happen to a replica's sender task once its TCP connection actually breaks (vs. just being slow)?

| Option | Description | Selected |
|--------|-------------|----------|
| Sender task exits, channel just fills | No special-casing — disconnected and backpressured are mechanically identical | ✓ |
| Detect and log it distinctly | Same mechanical handling, but explicitly distinguished for observability/DESIGN.md | |

**User's choice:** Sender task exits, channel just fills.

---

## Channel capacity & disconnected-replica semantics

**Question:** What capacity should each per-replica bounded replication channel have?

| Option | Description | Selected |
|--------|-------------|----------|
| 256 | Smaller end of CLAUDE.md's 256–1024 suggested range | ✓ |
| 1024 | More burst tolerance, bigger number to justify | |
| You decide | Claude picks a defensible constant | |

**User's choice:** 256.

**Question:** If a replica's channel is full and Wait-mode blocks, should only ONE write ever be "waiting" to enqueue per replica at a time (serialized), or can multiple concurrent writes each be independently blocked?

| Option | Description | Selected |
|--------|-------------|----------|
| Serialized — one waiter per replica | Exactly one producer per replica; only one task ever blocked regardless of write volume | ✓ |
| One attempt per write, independently blocked | Each write spawns its own blocked task — grows with write volume, the thing REPL-03 rules out | |

**User's choice:** Serialized — one waiter per replica.

---

## Producer architecture feeding replica channels

**Question:** Should Phase 3 build a shared, append-only in-memory op log now (each replica's producer reads forward through it by its own cursor), or something else?

| Option | Description | Selected |
|--------|-------------|----------|
| Shared append-only op log | Appended as a side effect of ApplyLocal's existing critical section; each replica's producer walks it independently. Doubles as Phase 4's CONV-01/CONV-03 foundation | ✓ |
| Direct fan-out at apply time, no shared log | Simpler now, but Phase 4 would need to build a replay/catch-up log from scratch anyway | |

**User's choice:** Shared append-only op log.
**Notes:** This decision resolves the apparent REQUIREMENTS.md REPL-02 tension (blocking Wait backpressure that must never block the client's ack path) — the op-log append is cheap and always succeeds; only each replica's own dedicated producer ever experiences the Wait block.

---

## Degraded-replica observability

**Question:** Does Phase 3 need any visible signal when a replica's channel is backpressured/full, or is "no crash, no slowdown" enough with nothing exposed?

| Option | Description | Selected |
|--------|-------------|----------|
| Expose lag/backpressure state | Per-replica cursor vs. Primary's LastAppliedSeq (lag count) and/or a "channel full" indicator | ✓ |
| No added observability | Tests only assert externally-visible guarantees via timing/indirect signals | |

**User's choice:** Expose lag/backpressure state.

---

## Claude's Discretion

- Exact shape/type of the shared op log (e.g., `List<T>` under the existing `_applyLocalLock` vs. a dedicated type).
- Whether each replica's "producer" (log cursor → channel) and "sender" (channel → socket) are one task or two cooperating tasks.
- Exact form of the observability surface (lag count only, a bool, or both) and where it's exposed.
- Whether the op log needs trimming within Phase 3 — no, per already-accepted v1 unbounded-replay-log simplification (REPL-V2-01 deferred).

## Deferred Ideas

None — discussion stayed within phase scope.
