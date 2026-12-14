# Phase 2: Node Listeners — Primary Writes & Local Reads - Pattern Map

**Mapped:** 2026-12-13
**Files analyzed:** 7 (3 new source, 1 modified source, 3 new test files + 1 test-infra file)
**Analogs found:** 7 / 7 (all have a direct same-codebase analog — this is a greenfield networking layer sitting directly on top of Phase 1's finished protocol/storage layer, so the "analogs" are Phase 1's own files plus RESEARCH.md's synthesized patterns where no prior socket code exists yet)

## File Classification

| New/Modified File | Role | Data Flow | Closest Analog | Match Quality |
|-------------------|------|-----------|-----------------|---------------|
| `src/DistributedCache/Networking/NodePorts.cs` | config | — (static constants) | `src/DistributedCache/Protocol/Messages.cs` (`ProtocolJson` static class) | role-match (static, process-wide constant holder, same namespace-style doc conventions) |
| `src/DistributedCache/Networking/NodeServer.cs` | controller (connection/request handler) + service (accept-loop lifecycle) | request-response, event-driven (async accept loop) | `src/DistributedCache/Protocol/MessageFraming.cs` (framing call conventions) + `src/DistributedCache/Storage/KeyValueStore.cs` (apply-path branching, locking discipline) | role-match — no prior socket code exists in this repo; this file is the first of its kind. Closest real analogs are the two Phase 1 modules it directly composes. |
| `src/DistributedCache/Networking/CacheClient.cs` | service (client-side RPC wrapper) | request-response (pipelined, correlated by RequestId) | `src/DistributedCache/Protocol/MessageFraming.cs` (same `WriteMessageAsync`/`ReadMessageAsync` calls, mirrored client-side) | role-match — same reasoning as NodeServer; it is MessageFraming's other, client-side consumer. |
| `src/DistributedCache/Program.cs` (modified) | config/bootstrap | event-driven (process startup) | Itself (Phase 1 placeholder, same file) — no other bootstrap file exists | exact (file being replaced in place, same location/namespace) |
| `tests/DistributedCache.Tests/NodeClusterFixture.cs` (new) | test (fixture/harness) | request-response (test setup/teardown) | `tests/DistributedCache.Tests/DribbleStream.cs` (deterministic test-seam precedent, not timing-based) | role-match — DribbleStream is this repo's only prior "test infrastructure helper type" |
| `tests/DistributedCache.Tests/NodeClusterCollection.cs` (new) | test (xUnit collection definition) | — | RESEARCH.md Code Examples section (no prior `[CollectionDefinition]` exists in repo — Phase 1 tests run in the default parallel collection) | no analog in repo — use RESEARCH.md's synthesized example verbatim |
| `tests/DistributedCache.Tests/PrimaryWriteTests.cs`, `LocalReadTests.cs`, `ReplicaLocalReadTests.cs`, `ReplicaRejectsWritesTests.cs`, `PipeliningTests.cs` | test (integration, socket-based) | request-response | `tests/DistributedCache.Tests/MessageFramingTests.cs` (Arrange/Act/Assert shape, `[Fact]`/`[Theory]` naming convention `Method_Condition_ExpectedResult`) + `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs` (deterministic concurrency proof style, no `Task.Delay`) | role-match — same test project, same naming/assertion conventions, new transport layer |

## Pattern Assignments

### `src/DistributedCache/Networking/NodePorts.cs` (config, static constants)

**Analog:** `src/DistributedCache/Protocol/Messages.cs` lines 63-77 (`ProtocolJson` static holder class)

**Pattern to copy — static class as a single named-constant holder, with an XML-doc explaining *why* this is the one place these values live:**
```csharp
// src/DistributedCache/Protocol/Messages.cs:70-77
public static class ProtocolJson
{
    public static readonly JsonSerializerOptions Options = new()
    {
        Converters = { new JsonStringEnumConverter() },
        WriteIndented = false
    };
}
```

**Apply as:**
```csharp
namespace DistributedCache.Networking;

/// <summary>
/// Fixed, known loopback TCP ports per node role (D-20) — named constants, not
/// ephemeral/OS-assigned port 0. Phase 3's Primary dials ReplicaB/ReplicaC directly
/// using these same constants when it opens its outgoing replica connections.
/// </summary>
public static class NodePorts
{
    public const int Primary = 15001;
    public const int ReplicaB = 15002;
    public const int ReplicaC = 15003;
}
```
Follow the project's XML-doc style throughout: every public type/member gets a `<summary>` explaining *why*, with a decision-ID callout (`D-20`) exactly like Phase 1's files reference `D-01`..`D-14` inline (see `Messages.cs` lines 36-53 for the density/style expected).

---

### `src/DistributedCache/Networking/NodeServer.cs` (controller + service, request-response / event-driven)

**No same-role analog exists yet** — this is the first socket-handling file in the repo. It is a direct composition of two already-read Phase 1 modules plus RESEARCH.md's synthesized Pattern 1/Pattern 2. Build it exactly per RESEARCH.md's Architecture Patterns section (already fully worked out and cites this repo's own files):

**Imports pattern** — mirror `MessageFraming.cs` lines 1-4 for using-directive ordering (BCL namespaces first, then project namespaces, no blank-line grouping beyond that):
```csharp
using System.Net;
using System.Net.Sockets;
using System.Threading.Channels;
using DistributedCache.Protocol;
using DistributedCache.Storage;

namespace DistributedCache.Networking;
```

**Framing calls — copy verbatim, same signature/ConfigureAwait discipline as `MessageFraming.cs`:**
```csharp
// Source: src/DistributedCache/Protocol/MessageFraming.cs:61, 82
await MessageFraming.WriteMessageAsync(stream, response, ct).ConfigureAwait(false);
var request = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, ct).ConfigureAwait(false);
if (request is null) { /* peer closed cleanly between messages — same null-return convention as ReadMessageAsync's own doc comment, MessageFraming.cs:93-95 */ }
```

**Op routing / apply-path branching — copy the exact guard Phase 1 already enforces, do not re-derive it:**
```csharp
// Source: src/DistributedCache/Storage/KeyValueStore.cs:82-85, 108-111
// ApplyLocal/ApplyReplicated both throw ArgumentOutOfRangeException for Op.Get —
// NodeServer.Handle() MUST branch Op.Get to store.TryGetEntry BEFORE any role check,
// exactly as RESEARCH.md Pattern 2 (lines 250-267) specifies:
private CacheResponse Handle(CacheRequest request)
{
    if (request.Op == Op.Get)
    {
        return store.TryGetEntry(request.Key, out var entry)
            ? new CacheResponse(ResponseStatus.Ok, entry.Value, entry.Seq, request.RequestId)
            : new CacheResponse(ResponseStatus.NotFound, null, 0, request.RequestId);
    }

    if (!isPrimary)
    {
        return new CacheResponse(ResponseStatus.NotPrimary, null, 0, request.RequestId); // D-13/D-14
    }

    var seq = store.ApplyLocal(request.Op, request.Key, request.Value);
    return new CacheResponse(ResponseStatus.Ok, request.Value, seq, request.RequestId);
}
```

**Single-writer-per-socket fan-in channel — copy RESEARCH.md Pattern 1 verbatim (lines 196-237 of 02-RESEARCH.md); this is the one non-obvious plumbing piece and it is fully worked out there, including the exact `UnboundedChannelOptions` flags (`SingleReader = true, SingleWriter = false`) and the fire-and-forget `Task.Run` dispatch that satisfies D-15.**

**Error handling / shutdown pattern — copy RESEARCH.md's shutdown-ordering example (02-RESEARCH.md lines 405-426):** close the `TcpClient` to unblock a pending read rather than relying on `CancellationToken`-based read cancellation (Pitfall 2 — confirmed against `dotnet/runtime` issue tracker, not this repo's code, since no prior shutdown code exists to copy from).

**Locking discipline to carry over from `KeyValueStore.cs`:** NodeServer must never hold any lock across an `await` (same discipline as `_applyLocalLock` in `KeyValueStore.cs:91-96`, which is scoped to pure in-memory work only) — not directly reused code, but the same non-negotiable discipline this codebase already established in Phase 1 and that CLAUDE.md requires project-wide.

---

### `src/DistributedCache/Networking/CacheClient.cs` (service, request-response/pipelined)

**No same-role analog exists yet** — mirrors `MessageFraming.cs`'s two call sites from the client side. Build exactly per RESEARCH.md Pattern 3 (02-RESEARCH.md lines 270-333), which is fully worked out including the register-before-send ordering and `RunContinuationsAsynchronously` TCS flag.

**Imports pattern** — same convention as above (BCL first, then `DistributedCache.Protocol`):
```csharp
using System.Collections.Concurrent;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using DistributedCache.Protocol;

namespace DistributedCache.Networking;
```

**Framing calls — identical pattern to NodeServer, same project convention:**
```csharp
// Source: src/DistributedCache/Protocol/MessageFraming.cs:61, 82 (same module, client side)
await MessageFraming.WriteMessageAsync(_stream, request, ct).ConfigureAwait(false);
var response = await MessageFraming.ReadMessageAsync<CacheResponse>(_stream, ct).ConfigureAwait(false);
```

**Core correlation pattern — copy RESEARCH.md Pattern 3 verbatim** (register the `TaskCompletionSource<CacheResponse>` in the `ConcurrentDictionary<long, TaskCompletionSource<CacheResponse>>` **before** writing the request frame — the race this guards against is explicitly named in RESEARCH.md's Anti-Patterns section).

**Error handling pattern — RESEARCH.md Pattern 3's reader-loop catch block** (02-RESEARCH.md lines 320-332): on any exception from the reader loop, drain `_pending` and `TrySetException` on every still-waiting caller rather than leaving them hung — this is the one error-handling idiom to copy precisely, as there's no equivalent in Phase 1 (Phase 1 has no background loops).

---

### `src/DistributedCache/Program.cs` (modified — config/bootstrap)

**Analog:** itself, current placeholder (3 lines) — being fully replaced.

**Current state to replace:**
```csharp
// src/DistributedCache/Program.cs:1-3
Console.WriteLine("DistributedCache: node bootstrap not yet implemented (Phase 2).");
```

**Shape to replace it with** (per RESEARCH.md's Recommended Project Structure, 02-RESEARCH.md lines 168-181, and Pitfall 4's single-parameterized-`NodeServer`-type recommendation):
```csharp
using DistributedCache.Networking;
using DistributedCache.Storage;

var primary = new NodeServer(isPrimary: true, new KeyValueStore(), NodePorts.Primary);
var replicaB = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);
var replicaC = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaC);

// start all three, keep process alive — see RESEARCH.md shutdown-ordering example
// for the StopAsync shape referenced by NodeClusterFixture in tests.
```

---

### Test files — `tests/DistributedCache.Tests/NodeClusterFixture.cs`, `NodeClusterCollection.cs`

**Analog (fixture style):** `tests/DistributedCache.Tests/DribbleStream.cs` — this repo's only precedent for "a small, purpose-built test-infrastructure type instead of a timing hack." Same XML-doc convention: explain *why* this exists and explicitly call out that it replaces a `Task.Delay`/`Thread.Sleep` approach.

```csharp
// Source: tests/DistributedCache.Tests/DribbleStream.cs:1-13 (doc-comment style to mirror)
/// <summary>
/// A read-only Stream wrapping a fixed byte[] buffer that yields at most
/// maxBytesPerRead bytes per call... This exists instead of Task.Delay-based timing
/// tricks, which PITFALLS.md and CLAUDE.md both call out as a source of flaky tests.
/// </summary>
```

**Analog (collection definition):** none in-repo — copy RESEARCH.md's Code Example verbatim (02-RESEARCH.md lines 386-403):
```csharp
[CollectionDefinition("NodeCluster", DisableParallelization = true)]
public class NodeClusterCollection { }

[Collection("NodeCluster")]
public class PrimaryWriteTests { /* ... */ }
```
D-21 requires every socket/integration test class in this phase to carry `[Collection("NodeCluster")]`.

**Fixture shutdown pattern — copy RESEARCH.md's shutdown-ordering example** (02-RESEARCH.md lines 405-426) into `NodeClusterFixture.StopAsync` / `DisposeAsync`, since the fixture must actually release the fixed ports between sequential test classes (Open Question 1 in RESEARCH.md — explicitly flagged as a correctness requirement, not production polish, given D-21's serialization).

---

### Test files — `PrimaryWriteTests.cs`, `LocalReadTests.cs`, `ReplicaLocalReadTests.cs`, `ReplicaRejectsWritesTests.cs`, `PipeliningTests.cs`

**Analog:** `tests/DistributedCache.Tests/MessageFramingTests.cs` (naming/structure) + `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs` (deterministic-concurrency-proof style)

**Naming convention to copy** (from `MessageFramingTests.cs`, e.g. lines 24, 37, 59, 95, 106, 117, 128, 138):
```
MethodOrScenario_Condition_ExpectedResult
```
e.g. `WriteThenRead_SingleMessage_RoundTripsThroughMemoryStream`, `Read_NegativeLengthPrefix_ThrowsProtocolException`. Phase 2 tests should follow the same `Scenario_Condition_Expectation` shape, e.g. `Set_OnPrimary_AcksWithAssignedSeq`, `Set_OnReplica_ReturnsNotPrimaryAndKeepsConnectionOpen`, `Get_OnReplicaWithPreSeededStore_ReturnsFromOwnStoreNotProxied`.

**Arrange/Act/Assert shape — copy directly from `MessageFramingTests.cs:24-34`:**
```csharp
[Fact]
public async Task WriteThenRead_SingleMessage_RoundTripsThroughMemoryStream()
{
    var original = SampleRequest();
    using var stream = new MemoryStream();

    await MessageFraming.WriteMessageAsync(stream, original, CancellationToken.None);
    stream.Position = 0;
    var decoded = await MessageFraming.ReadMessageAsync<CacheRequest>(stream, CancellationToken.None);

    Assert.Equal(original, decoded);
}
```
Apply the same shape against real sockets: Arrange (start `NodeClusterFixture`, connect a `CacheClient`), Act (`await client.SetAsync(...)`), Assert (`Assert.Equal(ResponseStatus.Ok, response.Status)` / assert the seq / assert a direct `store.TryGetEntry` on the target node's own `KeyValueStore` for the "own store, not proxied" tests per RESEARCH.md's Phase Requirements → Test Map row for `ReplicaLocalReadTests`).

**Deterministic-concurrency proof style — copy from `KeyValueStoreConcurrencyTests.cs:1-13, 61-63`** for `PipeliningTests.cs`: no `Task.Delay`/`Thread.Sleep` anywhere in arrange/act; use `Task.WhenAll` plus a test-only completion gate (RESEARCH.md Pitfall 5's `BeforeHandle`-style hook) to prove out-of-order completion deterministically, exactly as `KeyValueStoreConcurrencyTests` uses `Task.WhenAll(writers)` + `cts.Cancel()` rather than any sleep to coordinate phases.

```csharp
// Source: tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs:12-13
// "Deterministic: no Thread.Sleep/Task.Delay anywhere -- the CancellationTokenSource is a
// completion signal from Task.WhenAll(writers), not a timing-based wait."
```

**`[Trait("Category", ...)]` convention — copy from `KeyValueStoreConcurrencyTests.cs:13`:** socket-based integration tests in this phase should consider `[Trait("Category", "Integration")]` per CLAUDE.md's own Development Tools guidance ("Tag socket-based integration tests... so they can be run/filtered independently").

---

## Shared Patterns

### MessageFraming calls (every networking file)
**Source:** `src/DistributedCache/Protocol/MessageFraming.cs:61-80, 82-126`
**Apply to:** `NodeServer.cs`, `CacheClient.cs` — both are pure consumers, zero changes to this file (only `Messages.cs` gets the new `ResponseStatus.NotPrimary` enum value per D-14).
```csharp
await MessageFraming.WriteMessageAsync(stream, message, ct).ConfigureAwait(false);
var message = await MessageFraming.ReadMessageAsync<T>(stream, ct).ConfigureAwait(false);
// null return => peer closed cleanly between messages; not an error.
```

### `ResponseStatus.NotPrimary` addition (D-14)
**Source:** `src/DistributedCache/Protocol/Messages.cs:21-27`
**Apply to:** `Messages.cs` itself — the only Phase 1 file actually touched this phase.
```csharp
public enum ResponseStatus
{
    Ok,
    NotFound,
    NotCaughtUp,
    Error,
    NotPrimary // D-14: additive, not a breaking schema change
}
```

### Op-before-role branching (NodeServer's one real business-logic decision)
**Source:** `src/DistributedCache/Storage/KeyValueStore.cs:82-85, 108-111` (the throw-on-Get guards that make this mandatory)
**Apply to:** `NodeServer.Handle(CacheRequest)` — `Op.Get` must be branched away from the apply path *before* any `isPrimary` check. This is the single most important derived rule from reading Phase 1's code directly; RESEARCH.md's Pitfall 1 names it explicitly.

### Single-writer-per-socket (NetworkStream concurrency rule)
**Source:** CLAUDE.md "What NOT to Use" table (project-wide rule, not from existing code — no prior socket code exists) + RESEARCH.md Pattern 1 (02-RESEARCH.md lines 183-237)
**Apply to:** `NodeServer.cs` (per-connection fan-in `Channel<CacheResponse>` + 1 writer task) and implicitly `CacheClient.cs` (only its own background reader loop may call `ReadMessageAsync`; only `SendAsync` calls `WriteMessageAsync`, and since `CacheClient` has exactly one physical connection with potentially many concurrent `SendAsync` callers, `CacheClient`'s writes likely need the same single-writer discipline — e.g. a lightweight send-side lock/channel — even though D-19 doesn't spell this out explicitly; flag this as an implementation detail the planner should make explicit in the `CacheClient` task).

### Deterministic test synchronization (no Task.Delay/Thread.Sleep)
**Source:** `tests/DistributedCache.Tests/DribbleStream.cs:1-13` and `tests/DistributedCache.Tests/KeyValueStoreConcurrencyTests.cs:1-13`
**Apply to:** all new Phase 2 test files, especially `PipeliningTests.cs` — use a test-only completion gate (`TaskCompletionSource` or similar), never a sleep, to prove ordering/concurrency claims.

### XML-doc density and decision-ID cross-referencing
**Source:** every Phase 1 file (`Messages.cs`, `MessageFraming.cs`, `KeyValueStore.cs`) — every public type/member has a `<summary>` that explains *why*, often citing a `D-NN` decision ID or a `PITFALLS.md`/`ARCHITECTURE.md` reference.
**Apply to:** all new Phase 2 files — `NodeServer`, `CacheClient`, `NodePorts` should all carry the same doc density, citing `D-13` through `D-21` as appropriate (e.g. `NodePorts` cites `D-20`, the `NotPrimary` branch cites `D-13`/`D-14`, the fan-in channel cites the CLAUDE.md `NetworkStream` rule).

## No Analog Found

| File | Role | Data Flow | Reason |
|------|------|-----------|--------|
| `src/DistributedCache/Networking/NodeServer.cs` | controller/service | event-driven accept loop | First socket-accepting code in the repo — no prior `TcpListener` usage exists anywhere. Use RESEARCH.md Pattern 1/Pattern 2 (fully worked, cites this repo's own Phase 1 files) as the authoritative source instead of a codebase analog. |
| `src/DistributedCache/Networking/CacheClient.cs` | service | pipelined request-response | First socket-connecting client code in the repo — no prior `TcpClient` usage exists. Use RESEARCH.md Pattern 3 (fully worked) instead. |
| `tests/DistributedCache.Tests/NodeClusterCollection.cs` | test (xUnit collection def) | — | No `[CollectionDefinition]` exists anywhere in the current test project (Phase 1 tests all run in the default parallel collection). Use RESEARCH.md's Code Example (02-RESEARCH.md lines 386-403) verbatim. |

## Metadata

**Analog search scope:** `src/DistributedCache/**/*.cs`, `tests/DistributedCache.Tests/**/*.cs` (excluding `obj/`/`bin/` generated files)
**Files scanned:** `Program.cs`, `Protocol/Messages.cs`, `Protocol/MessageFraming.cs`, `Storage/KeyValueStore.cs`, `DribbleStream.cs`, `MessageFramingTests.cs`, `ProtocolMessageTests.cs`, `KeyValueStoreTests.cs`, `KeyValueStoreConcurrencyTests.cs`, both `.csproj` files
**Pattern extraction date:** 2026-12-13
