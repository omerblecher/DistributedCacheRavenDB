---
status: complete
quick_id: 261213-ml5
date: 2026-12-13
---

# Quick Task 261213-ml5: Replace hardcoded magic numbers in MessageFraming.cs with named constants

## What changed

`src/DistributedCache/Protocol/MessageFraming.cs` previously hardcoded the 4-byte big-endian
length-prefix header width as bare integer literals at six call sites across
`WriteMessageAsync` and `ReadMessageAsync` (`new byte[4 + payload.Length]`, `frame.AsSpan(0, 4)`,
`frame.AsSpan(4)`, `new byte[4]`, `header.AsMemory(0, 1)`, `header.AsMemory(1, 3)`).

Added three private constants:
- `HeaderLengthBytes = sizeof(int)` — the header width, tied to `int` rather than the literal `4`.
- `HeaderProbeBytes = 1` — bytes read via the plain `ReadAsync` clean-EOF probe.
- `HeaderRemainderBytes = HeaderLengthBytes - HeaderProbeBytes` — derived, not hardcoded, so the
  1/3 split can never drift out of sync with the header width.

All six literal sites now reference these constants. `MaxFrameBytes` (the unrelated 4 MiB frame
size cap), the frame-layout XML doc prose, and all test files were explicitly left untouched —
the tests' own hand-built literal byte offsets remain the independent oracle proving the wire
format is byte-for-byte unchanged.

## Commit

- `0bd90b1`: refactor(261213-ml5): replace header-size magic numbers with named constants

## Verification

- Build: clean, 0 warnings/errors.
- `dotnet test --filter "FullyQualifiedName~MessageFramingTests"`: 9/9 passed.
- Full solution suite (post-merge, with Phase 01-02's KeyValueStore also present): 29/29 passed.
- Residual-literal grep gate (comment-filtered): 0 matches.
- `git diff --stat` at merge time: exactly one source file changed.

## Deviations

None. Pure behavior-preserving refactor; no wire-format or test changes.

## Note

This SUMMARY.md was reconstructed by the orchestrator after the original (written by the
executor in its worktree) was lost to a `git worktree remove --force` run before the file had
been rescued — the executor had correctly left it uncommitted per instructions ("orchestrator
commits docs"), but the orchestrator's cleanup skipped the rescue-before-removal step that
`execute-phase`'s worktree cleanup path normally performs. Content here is reconstructed from
the merged commit diff and the executor's completion report, not from the original file.
