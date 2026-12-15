---
phase: quick-261215-nih
plan: 01
type: execute
wave: 1
depends_on: []
files_modified:
  - src/DistributedCache/Networking/NodeServer.cs
  - src/DistributedCache/Networking/ReplicationSender.cs
  - DESIGN.md
autonomous: true
requirements: [QUICK-261215-nih]

must_haves:
  truths:
    - "All existing xUnit tests still pass after the refactor (ordering, backpressure, reconnect, read-your-writes)"
    - "A dropped client/replication connection on NodeServer produces one timestamped log line"
    - "A failed inline replicated apply on a replica produces one timestamped log line instead of a silent swallow"
    - "DESIGN.md's line-budget bullet reports both total src/ lines and code-only lines, and the numbers match the post-refactor tree"
    - "Total src/ line count does not grow beyond the pre-refactor 1,904"
  artifacts:
    - path: "src/DistributedCache/Networking/NodeServer.cs"
      provides: "HandleConnectionAsync with unified catch filters + two extracted private methods"
      contains: "when (ex is EndOfStreamException or IOException or ObjectDisposedException or ProtocolException)"
    - path: "src/DistributedCache/Networking/ReplicationSender.cs"
      provides: "RunConnectionLoopAsync with unified catch filter + extracted teardown helper"
      contains: "TeardownAttemptAsync"
    - path: "DESIGN.md"
      provides: "Accurate line-budget bullet"
      contains: "lines of actual code"
  key_links:
    - from: "NodeServer.HandleConnectionAsync"
      to: "ApplyReplicatedInlineAsync"
      via: "awaited inline before reading next frame (ordering guarantee)"
      pattern: "await ApplyReplicatedInlineAsync"
    - from: "NodeServer.HandleConnectionAsync"
      to: "DispatchClientRequest"
      via: "synchronous call that starts a fire-and-forget Task.Run (D-15, NOT awaited)"
      pattern: "DispatchClientRequest\\(request"
    - from: "ReplicationSender.RunConnectionLoopAsync finally"
      to: "TeardownAttemptAsync"
      via: "awaited in finally"
      pattern: "await TeardownAttemptAsync"
---

<objective>
Apply four user-confirmed code-quality fixes (NOT exploratory -- do not re-litigate scope):
(1) DESIGN.md line-budget bullet reports code-only lines alongside total lines;
(2) NodeServer.HandleConnectionAsync: unify catch blocks, log connection exit, extract the inline replicated-apply fast path and the fire-and-forget client dispatch into private methods;
(3) ReplicationSender.RunConnectionLoopAsync: unify the four plain fault catches, extract the finally teardown into a helper;
(4) Log the one currently-silent inline replicated-apply catch in NodeServer -- nowhere else.

Purpose: shorter, more legible connection-handling methods with identical behavior, and an honest line-count claim in DESIGN.md.
Output: modified NodeServer.cs, ReplicationSender.cs, DESIGN.md. Behavior-preserving; all tests green.

Ordering note: DESIGN.md is edited LAST (Task 3) because the refactor changes the line counts; the numbers written must reflect the final tree, recomputed with the same counting method.
</objective>

<execution_context>
@$HOME/.claude/get-shit-done/workflows/execute-plan.md
@$HOME/.claude/get-shit-done/templates/summary.md
</execution_context>

<context>
@.planning/STATE.md
@./CLAUDE.md
@DESIGN.md
@src/DistributedCache/Networking/NodeServer.cs
@src/DistributedCache/Networking/ReplicationSender.cs

<interfaces>
NodeServer.cs (relevant members, current):
- fields: `_listener` (TcpListener), `_store` (KeyValueStore), `_isPrimary` (bool)
- `public Func<CacheRequest, CancellationToken, Task>? BeforeHandle { get; set; }` (test seam)
- `private async Task HandleConnectionAsync(TcpClient client, CancellationToken ct)` -- lines ~162-320
- `private async Task<CacheResponse?> HandleAsync(CacheRequest request, CancellationToken ct)`
- `private CacheResponse? Handle(CacheRequest request)` -- returns null for replicated Set/Del
- `CacheResponse(ResponseStatus.Error, null, 0, request.RequestId)` is the error-response shape
- `responses` is `Channel.CreateUnbounded<CacheResponse>(SingleReader=true, SingleWriter=false)`

ReplicationSender.cs (relevant members, current):
- `private async Task RunConnectionLoopAsync(Connection? first, CancellationToken ct)` -- lines ~284-432
- per-attempt locals: `TcpClient? tcpClient`, `Channel<ReplicatedOp>? channel`, `Task? producerTask`, `Task? senderTask`, `CancellationTokenSource? attemptCts`, `bool attemptFailed`
- fields used by teardown: `_isConnectionFaulted` (int), `_reconnectAttempts` (long), `_replicaName`, `ReconnectLogInterval` (const 20), `ReconnectDelay`
- existing log style: `Console.WriteLine($"[{DateTime.UtcNow:O}] ReplicationSender({_replicaName}): ...")`
</interfaces>

Line counter (Git Bash; excludes obj/bin; "comment" = lines whose first non-space chars are `//`, which covers `///` XML docs):

    find /c/code/DistributedCacheRavenDB/src -name '*.cs' -not -path '*/obj/*' -not -path '*/bin/*' -print0 | xargs -0 awk '{t++} /^[[:space:]]*$/{b++; next} /^[[:space:]]*\/\//{c++; next} END{print "total="t, "blank="b, "comment="c, "code="t-b-c}'

Pre-refactor baseline (user-verified): total=1904, code=843 (886 comment, 173 blank). Run the counter once BEFORE Task 1 edits and record its output in the SUMMARY as the calibration baseline (if the script's code figure differs from 843 by a few lines due to edge cases, that's fine -- use the script consistently for the post-refactor figure).
</context>

<tasks>

<task type="auto">
  <name>Task 1: Refactor NodeServer.HandleConnectionAsync (fixes 2a-2d + 4)</name>
  <files>src/DistributedCache/Networking/NodeServer.cs</files>
  <action>
First run the line counter from the context block and record the baseline.

All edits are behavior-preserving except the two added log lines.

2a. Replace the four frame-read catch clauses (EndOfStreamException, IOException, ObjectDisposedException, ProtocolException -- each just `break`) with a single `catch (Exception ex) when (ex is EndOfStreamException or IOException or ObjectDisposedException or ProtocolException)` whose body is `break;`. Do NOT broaden it: OperationCanceledException must still propagate out of the loop exactly as today. If `ex` is unused and triggers a warning, keep the filter form anyway (the variable is required for the `when` pattern); no extra suppression needed unless the build treats warnings as errors.

2b. In the `finally` block's writer-task drain, replace the IOException and ObjectDisposedException catches with one `catch (Exception ex) when (ex is IOException or ObjectDisposedException)` containing a single comment merging the two existing ones (e.g. "Peer gone / stream already closed -- nothing more to do."). No logging here (per fix 4 scope).

2c. Add exactly one timestamped log line when the connection's read loop is over, placed at the top of the existing `finally` block (before `responses.Writer.TryComplete()`), so it fires for every exit path (break on EOF/fault, clean null EOF, cancellation) without changing control flow. Style must match ReplicationSender: `Console.WriteLine($"[{DateTime.UtcNow:O}] NodeServer({(_isPrimary ? "primary" : "replica")}): connection closed.");` -- do NOT read `client.Client.RemoteEndPoint` (can throw on a closed socket inside a finally).

2d(i). Extract the body of the `if (!_isPrimary && request.Op != Op.Get && request.Op != Op.Hello && request.Seq > 0)` branch into `private async Task ApplyReplicatedInlineAsync(CacheRequest request, CancellationToken ct)`. The call site becomes `await ApplyReplicatedInlineAsync(request, ct).ConfigureAwait(false);` followed by `continue;` -- it MUST be awaited inline before the next frame read (this is the per-connection ordering guarantee). The routing condition stays in HandleConnectionAsync. Move the long "Ordering fix (found during 03-05's backpressure fact...)" rationale comment into the new method's `/// <summary>` XML doc, keeping its substance intact (ApplyReplicated single-consumer seq-order invariant, the observed LastAppliedSeq race, why Op.Get AND Op.Hello are excluded / CR-02 / CONV-01 / VERIFICATION gap 1, why inline costs nothing because Handle returns null). Leave a one-line `//` at the call site pointing to the method doc (e.g. "Replicated Set/Del: apply inline, in wire order -- see ApplyReplicatedInlineAsync."). Keep the "condition has already narrowed this to a replicated Set/Del ... Handle returns null" comment next to the `Handle(request);` call.

Fix 4 (in that same extracted method): the `catch (Exception)` that currently only swallows becomes `catch (Exception ex)` and logs one line, then still swallows (no rethrow, connection stays up): `Console.WriteLine($"[{DateTime.UtcNow:O}] NodeServer(replica): inline replicated apply failed for key '{request.Key}' seq {request.Seq}: {ex.Message}");`. Keep the existing "No caller is waiting ... swallow rather than tear down the connection" comment (update "below" wording to reference DispatchClientRequest).

2d(ii). Extract the `_ = Task.Run(async () => { ... }, ct);` block into `private void DispatchClientRequest(CacheRequest request, ChannelWriter<CacheResponse> responses, CancellationToken ct)` whose body is that same `_ = Task.Run(...)` unchanged (BeforeHandle -> HandleAsync -> catch-all producing `ResponseStatus.Error` response with request.RequestId (D-16) -> skip enqueue on null -> WriteAsync swallowing ChannelClosedException). It is synchronous (`void`) so the caller does NOT await the handler -- this preserves D-15 pipelining. Call site: `DispatchClientRequest(request, responses.Writer, ct);`. Move the "D-15: dispatch to its own task and immediately loop back ... never await the handler here, or pipelining is lost" comment into the method's XML doc (and keep a short `// D-15` note at the call site); keep the D-16 and null-response comments inside the method body.

Do not touch any other empty catches (AcceptLoopAsync, HandleAsync, DisposeAsync). Do not change any other method. Net line change for this file should be roughly neutral or negative (catch merges save ~12 lines; extractions add signatures/braces).
  </action>
  <verify>
    <automated>cd /c/code/DistributedCacheRavenDB && dotnet build src/DistributedCache 2>&1 | tail -3 && dotnet test tests/DistributedCache.Tests 2>&1 | tail -5 && grep -c "await ApplyReplicatedInlineAsync" src/DistributedCache/Networking/NodeServer.cs && grep -c "DispatchClientRequest(request" src/DistributedCache/Networking/NodeServer.cs && grep -c "ex is EndOfStreamException or IOException or ObjectDisposedException or ProtocolException" src/DistributedCache/Networking/NodeServer.cs && grep -c "inline replicated apply failed" src/DistributedCache/Networking/NodeServer.cs && grep -c "connection closed" src/DistributedCache/Networking/NodeServer.cs && grep -c "Ordering fix" src/DistributedCache/Networking/NodeServer.cs && grep -c "D-15" src/DistributedCache/Networking/NodeServer.cs</automated>
  </verify>
  <done>Build succeeds with no new warnings-as-errors; all existing tests pass; each grep above returns >= 1; HandleConnectionAsync has exactly one catch on the frame read and one on the writer drain; the ordering-fix rationale (CR-02/CONV-01/LastAppliedSeq race), D-15 and D-16 rationale all still present in NodeServer.cs (relocated onto the new methods); no logging added to any catch other than the inline replicated-apply one.</done>
</task>

<task type="auto">
  <name>Task 2: Refactor ReplicationSender.RunConnectionLoopAsync (fixes 3a-3b)</name>
  <files>src/DistributedCache/Networking/ReplicationSender.cs</files>
  <action>
3a. Replace the four catches that only set `attemptFailed = true` (EndOfStreamException, IOException, SocketException, ObjectDisposedException) with one `catch (Exception ex) when (ex is EndOfStreamException or IOException or SocketException or ObjectDisposedException)` setting `attemptFailed = true;`. The old "EndOfStreamException : IOException -- must be caught ahead" comment becomes moot; replace it with a one-line comment that these are plain connection faults ("this attempt is over, retry"). Keep `catch (OperationCanceledException) { return; }` first and unchanged. Keep the `catch (ProtocolException)` clause SEPARATE with its full CR-01 / permanently-oversized-frame-retried-forever comment verbatim -- do not merge it.

3b. Extract the teardown portion of the `finally` block into `private async Task TeardownAttemptAsync(bool attemptFailed, TcpClient? tcpClient, Channel<ReplicatedOp>? channel, Task? producerTask, Task? senderTask, CancellationTokenSource? attemptCts)` containing, in the SAME order: the attemptFailed branch (set `_isConnectionFaulted` to 1 via Interlocked.Exchange; D-29 throttled log when `attempt > 0 && attempt % ReconnectLogInterval == 1`), `attemptCts?.Cancel()`, `channel?.Writer.TryComplete()`, `tcpClient?.Close()` with its dotnet/runtime#107209 comment, the bounded 2-second `Task.WhenAny(Task.WhenAll(tasks), Task.Delay(...))` drain wrapped in its best-effort catch-all (comments preserved, no logging added), and finally `attemptCts?.Dispose()`. The `finally` block in RunConnectionLoopAsync becomes `await TeardownAttemptAsync(attemptFailed, tcpClient, channel, producerTask, senderTask, attemptCts).ConfigureAwait(false);` then `current = null;` (current is a loop local -- keep that assignment in the caller). Give the helper a short `/// <summary>` stating it is the per-attempt teardown (fault flag + D-29 throttled log, cancel, complete channel, close socket to unblock in-flight write, bounded drain so a parked BeforeSend gate cannot wedge the supervisor). Preserve the order cancel -> complete -> close -> drain -> dispose exactly; closing before draining is what unblocks the sender.

Do not modify RunProducerAsync, RunSenderAsync, DisposeAsync or their catches. Leave the RunConnectionLoopAsync XML summary as-is (it still lists the fault exceptions accurately).
  </action>
  <verify>
    <automated>cd /c/code/DistributedCacheRavenDB && dotnet build src/DistributedCache 2>&1 | tail -3 && dotnet test tests/DistributedCache.Tests 2>&1 | tail -5 && grep -c "await TeardownAttemptAsync" src/DistributedCache/Networking/ReplicationSender.cs && grep -c "ex is EndOfStreamException or IOException or SocketException or ObjectDisposedException" src/DistributedCache/Networking/ReplicationSender.cs && grep -c "catch (ProtocolException)" src/DistributedCache/Networking/ReplicationSender.cs && grep -c "107209" src/DistributedCache/Networking/ReplicationSender.cs && grep -c "permanently" src/DistributedCache/Networking/ReplicationSender.cs</automated>
  </verify>
  <done>Build succeeds; all existing tests pass (including reconnect/replay and backpressure tests); each grep returns >= 1; RunConnectionLoopAsync has exactly three catch clauses on the attempt try (OperationCanceledException, unified fault filter, ProtocolException); CR-01, D-29, dotnet/runtime#107209 and bounded-drain rationale all still present.</done>
</task>

<task type="auto">
  <name>Task 3: Update DESIGN.md line-budget bullet with recomputed total and code-only counts (fix 1)</name>
  <files>DESIGN.md</files>
  <action>
Run the line counter from the context block on the post-refactor tree. Confirm total is <= 1904 (the pre-refactor baseline); if it is higher, revisit Tasks 1-2 to remove added bulk before continuing (only the two log lines are allowed growth, and the catch merges should more than offset them).

Edit only DESIGN.md line ~53 (the "**Line budget.**" bullet). Replace "`src/` sits at 1,904 lines against" with the recomputed figures in this form: "`src/` sits at {TOTAL} total lines (~{CODE} lines of actual code; the rest is XML-doc rationale tracing each decision back to its REQ-ID/D-number) against a stated ~400-600 target and ~1,500 ceiling." Use the counter's post-refactor numbers with thousands separator for the total (e.g. 1,8xx). Keep the remainder of the bullet verbatim ("Most growth went into the reconnect/replay supervisor ... A second pass would trim the observability surface to only what tests assert against."). Change nothing else in DESIGN.md.
  </action>
  <verify>
    <automated>cd /c/code/DistributedCacheRavenDB && grep -n "Line budget" DESIGN.md && grep -c "lines of actual code" DESIGN.md && grep -c "A second pass would trim the observability surface" DESIGN.md && find src -name '*.cs' -not -path '*/obj/*' -not -path '*/bin/*' -print0 | xargs -0 awk '{t++} /^[[:space:]]*$/{b++; next} /^[[:space:]]*\/\//{c++; next} END{print "total="t, "code="t-b-c}'</automated>
  </verify>
  <done>DESIGN.md bullet states both the total and code-only line counts, and both numbers exactly match the counter output on the final tree; total <= 1904; rest of bullet unchanged; `git diff --stat DESIGN.md` shows a single changed line.</done>
</task>

</tasks>

<threat_model>
## Trust Boundaries

| Boundary | Description |
|----------|-------------|
| TCP client/peer -> NodeServer frame reader | Untrusted bytes; malformed frames raise ProtocolException |
| Replica socket -> ReplicationSender | Peer may drop/misbehave; faults trigger retry |

## STRIDE Threat Register

| Threat ID | Category | Component | Disposition | Mitigation Plan |
|-----------|----------|-----------|-------------|-----------------|
| T-q-01 | Denial of Service | NodeServer unified catch filter | mitigate | Filter lists exactly the four prior types; OperationCanceledException and unexpected exceptions behave as before (no broadened swallowing) |
| T-q-02 | Denial of Service | NodeServer per-connection log + inline-apply log | accept | One line per connection close / per failed replicated op; loopback-only, no auth in scope (CLAUDE.md); volume bounded by connection/op rate |
| T-q-03 | Information Disclosure | Inline-apply failure log includes key + seq | accept | Keys are not secret in this assignment (no auth/TLS in scope); values are not logged |
| T-q-04 | Tampering | Refactor reordering of teardown/apply | mitigate | Plan pins exact ordering (inline await before next read; cancel->complete->close->drain->dispose); full test suite run after each code task |
</threat_model>

<verification>
- `dotnet test tests/DistributedCache.Tests` passes after Task 1 and again after Task 2.
- Line counter total after all tasks <= 1904; DESIGN.md numbers equal the counter output.
- `git diff` shows changes only in the three listed files.
</verification>

<success_criteria>
- HandleConnectionAsync and RunConnectionLoopAsync are materially shorter, with the extracted methods carrying the relocated rationale.
- Exactly two new Console.WriteLine calls in NodeServer.cs (connection closed; inline replicated apply failed); none added in ReplicationSender.cs.
- All tests green; no behavior change beyond the two log lines.
- DESIGN.md line-budget claim is accurate (total + code-only).
</success_criteria>

<output>
Create `.planning/quick/261215-nih-fix-design-md-line-count-accuracy-unify-/261215-nih-SUMMARY.md` when done (include baseline and final counter output).
</output>
