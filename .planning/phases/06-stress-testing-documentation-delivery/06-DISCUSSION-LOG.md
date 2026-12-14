# Phase 6: Stress Testing, Documentation & Delivery - Discussion Log

> **Audit trail only.** Do not use as input to planning, research, or execution agents.
> Decisions are captured in CONTEXT.md — this log preserves the alternatives considered.

**Date:** 2026-12-14
**Phase:** 6-Stress Testing, Documentation & Delivery
**Areas discussed:** Test suite scope, Stress test design, DESIGN.md content, Repo delivery hygiene

---

## Test suite scope

| Option | Description | Selected |
|--------|-------------|----------|
| Keep all 61, designate 3-5 | Leave full suite as-is, designate 3-5 tests mapping to DESIGN.md's guarantees | ✓ |
| Prune down to exactly 3-5 | Delete/consolidate the other 56 facts | |
| Reorganize into 3-5 top-level classes | Keep methods, consolidate files | |

**User's choice:** Keep all 61, designate 3-5
**Notes:** None — recommended option selected directly.

| Option | Description | Selected |
|--------|-------------|----------|
| It's one of the 5 | Stress test counts as one of the 3-5 named tests | ✓ |
| Separate from the 5 | Stress test sits outside the 3-5 count | |

**User's choice:** It's one of the 5

| Option | Description | Selected |
|--------|-------------|----------|
| My recommended 4 (happy-path, reconnect/redelivery, RYW-under-delay, degraded-replica) | Specific guarantee-to-test-file mapping | ✓ |
| Let me specify instead | User names the exact 4 tests themselves | |

**User's choice:** My recommended 4
**Notes:** Mapping locked as D-42 in CONTEXT.md; exact test method/file within each category left to Claude's discretion.

---

## Stress test design

| Option | Description | Selected |
|--------|-------------|----------|
| ~20-50 tasks, mixed nodes | Moderate concurrency, SET/DEL on Primary only, GET across all nodes | ✓ |
| Smaller, ~10 tasks | Lighter load, less race-exposure confidence | |
| Larger, 100+ tasks | Heavier load, risk of flakiness/backpressure-induced slowness | |

**User's choice:** ~20-50 tasks, mixed nodes

| Option | Description | Selected |
|--------|-------------|----------|
| Mixed SET/GET/DEL on shared + disjoint keys | Shared keys for race exposure, disjoint keys for deterministic assertions | ✓ |
| All shared keys only | Max contention, non-deterministic final state | |
| All disjoint keys only | Deterministic but doesn't exercise same-key races | |

**User's choice:** Mixed SET/GET/DEL on shared + disjoint keys

| Option | Description | Selected |
|--------|-------------|----------|
| Full combo (timeout + lost-write + no-exception + convergence assertions) | All four assertion types | ✓ |
| Simpler: completion + no exceptions only | Lighter assertion set | |

**User's choice:** Full combo

---

## DESIGN.md content

| Option | Description | Selected |
|--------|-------------|----------|
| The locked v2 list, one line each | Pull directly from REQUIREMENTS.md v2 section | ✓ |
| Fewer items, more narrative | 3-4 items with paragraphs each | |

**User's choice:** The locked v2 list, one line each

| Option | Description | Selected |
|--------|-------------|----------|
| True races under Wait backpressure | Cite BeforeSend/BeforeHandle seams + slow-vs-disconnected unobservability | ✓ |
| Something else | User names a different awkward scenario | |

**User's choice:** True races under Wait backpressure

| Option | Description | Selected |
|--------|-------------|----------|
| Yes, own it briefly | Address the 1,938-line overage in "what I'd change with more time" | ✓ |
| No, don't mention it | Leave line count out of DESIGN.md | |

**User's choice:** Yes, own it briefly

| Option | Description | Selected |
|--------|-------------|----------|
| First person, 1-2 pages, Claude drafts | "I chose X because Y" voice, Claude drafts from locked decisions | ✓ |
| Bullet-heavy, reference-style | Less narrative, more structured lists | |

**User's choice:** First person, 1-2 pages, Claude drafts

| Option | Description | Selected |
|--------|-------------|----------|
| Just line budget + ack-based pruning | Two items only in "what I'd change" | ✓ |
| Add more items | User wants additional items listed | |

**User's choice:** Just line budget + ack-based pruning

---

## Repo delivery hygiene

| Option | Description | Selected |
|--------|-------------|----------|
| Gitignore it | Assignment PDF gitignored, never committed | ✓ |
| Commit it | Include PDF in repo | |
| Leave untracked, do nothing | No gitignore entry, stays untracked | |

**User's choice:** Gitignore it

| Option | Description | Selected |
|--------|-------------|----------|
| Build/test steps + 1-paragraph overview | DOC-01 minimum plus one orienting paragraph | ✓ |
| Build/test steps only, nothing else | Pure minimal DOC-01 compliance | |

**User's choice:** Build/test steps + 1-paragraph overview

| Option | Description | Selected |
|--------|-------------|----------|
| You push it yourself | Claude commits locally, user handles/confirms final push | ✓ |
| Claude pushes automatically at the end | Claude pushes without extra confirmation | |

**User's choice:** You push it yourself

---

## Claude's Discretion

- Exact filename for the new stress test.
- Exact concurrent-task count within 20-50, and iteration count per task.
- Exact existing test method/file chosen to represent each of the 4 non-stress guarantee mappings.
- Exact bounded timeout values used in the stress test's deadlock-proof assertion.

## Deferred Ideas

None — discussion stayed fully within phase scope.
