<!-- GSD:project-start source:PROJECT.md -->
## Project

**Distributed Cache (RavenDB Home Assignment)**

A 3-node primary-replica in-memory cache system over raw TCP, built in C#/.NET as a take-home engineering assignment for RavenDB. One Primary node (Node A) accepts all writes (`SET`, `DEL`) and replicates them to two Replica nodes (Node B, Node C) over TCP streams; any of the three nodes can serve reads from its local in-memory store. All three nodes run in a single process over loopback (127.0.0.1) — an explicitly sanctioned shortcut in the assignment.

**Core Value:** A correct, defensible 3-node cache that satisfies the assignment's stated guarantees — read-your-writes, convergence after dropped/reconnected replica connections, safe concurrent access, and bounded backpressure — with every design decision documented in DESIGN.md and explainable in a follow-up conversation with the RavenDB team. Being able to defend 400 lines beats having built 1,500 that can't be explained.

### Constraints

- **Language/Runtime**: C#, .NET 8 (LTS) — per assignment requirement for a "current supported .NET version"
- **Transport**: Raw TCP only, via `TcpClient`/`TcpListener`/`Socket` — no higher-level RPC/messaging frameworks, no HTTP as transport
- **Storage**: In-memory only — no persistent disk storage, no existing DB/cache/store as a backing dependency
- **Security**: No TLS, no authentication — explicitly out of scope
- **Topology**: Fixed 3-node (1 primary, 2 replicas), single-process over loopback — no dynamic membership or leader election
- **Testing**: xUnit, 3-5 meaningful behavioral tests — favor high-value scenarios over line coverage
- **Timeline**: Due Thursday, 2026-12-17 (4 days) — why: hard external submission deadline set by RavenDB
- **Size**: Target ~400-600 lines; hard ceiling ~1,500 — why: assignment scope calibration explicitly signals over-build past that point
<!-- GSD:project-end -->

<!-- GSD:stack-start source:research/STACK.md -->
## Technology Stack

## Recommended Stack
### Core Technologies
| Technology | Version | Purpose | Why Recommended |
|------------|---------|---------|-----------------|
| .NET SDK | 8.0 (LTS) | Runtime/BCL | Already pinned by the assignment. .NET 8 includes `Stream.ReadExactlyAsync` (introduced .NET 7, stable in .NET 8) which is the single most important API for this project — it removes the need to hand-roll a "read until N bytes" loop. |
| `System.Net.Sockets.TcpListener` / `TcpClient` | BCL (no package) | Server accept loop + per-node client/server connections | Higher-level, allocation-light wrappers over `Socket` purpose-built for exactly this "connect, get a stream, read/write messages" scenario. See "Alternatives Considered" for why raw `Socket` is not worth it here. |
| `System.Net.Sockets.NetworkStream` | BCL | Byte stream abstraction over the accepted/connected socket | Returned by `TcpClient.GetStream()`. Supports `ReadAsync`/`WriteAsync`/`ReadExactlyAsync` directly — no need to wrap it in anything else at this scale. |
| `System.Buffers.Binary.BinaryPrimitives` | BCL | Encode/decode the 4-byte length prefix (and any other fixed-width fields) into a `Span<byte>` | Modern, allocation-free, endian-explicit replacement for `BitConverter`/`BinaryWriter` for this exact job. |
| `System.Collections.Concurrent.ConcurrentDictionary<string,string>` | BCL | The in-memory key-value store on every node | Lock-free reads, fine-grained per-bucket locking on writes, and it is the de-facto idiomatic choice for a shared mutable cache in .NET. See Pitfalls note below on `GetOrAdd`/`AddOrUpdate`. |
| `System.Threading.Channels` (`Channel<T>`) | BCL (`System.Threading.Channels`, in-box since .NET Core 3.0, no NuGet needed on .NET 8) | Queue between "primary applied a write" and "send it to replica N over its socket" | Bounded `Channel<T>` gives you backpressure and a single-consumer-per-socket model for free, with no custom locking. This is the standard modern primitive for producer/consumer handoff in .NET — see rationale below. |
| xUnit | 2.9.x (the version pulled in by the default `dotnet new xunit` template) | Test framework | The assignment specifies xUnit. The *default* SDK template (`dotnet new xunit`) still provisions xUnit v2.9.x, not v3 — v3 requires explicitly installing `xunit.v3.templates` and brings API churn (`IAsyncLifetime` now returns `ValueTask`, etc.) that buys nothing for a ~500-line take-home. Use the default template. |
### Supporting Libraries
| Library | Version | Purpose | When to Use |
|---------|---------|---------|-------------|
| `System.Text.Encoding.UTF8` | BCL | Encode/decode key and value strings into the length-prefixed payload | Every SET/GET/DEL message body. |
| `System.Threading.SemaphoreSlim` | BCL | Serialize concurrent writes to a single socket's `NetworkStream` when more than one call site could write to it | Only needed if something other than the single per-replica sender task could ever write to that socket (e.g., you later add heartbeats/ACKs on the same connection). If each socket has exactly one dedicated writer task (reading from its own `Channel<T>`), you don't need this at all — the channel itself serializes access. Keep it in your back pocket, don't reach for it by default. |
| `Microsoft.Extensions.Logging` (Console provider) *or* plain `Console.WriteLine` | — | Observability during manual testing / replica-down scenarios | Optional. For ~500 LOC, plain `Console.WriteLine`/`Console.Error.WriteLine` with timestamps is defensible and avoids pulling in DI container ceremony. Only reach for `Microsoft.Extensions.Logging` if you're already wiring up `Microsoft.Extensions.Hosting` for lifetime management (see Architecture research for that decision). |
### Development Tools
| Tool | Purpose | Notes |
|------|---------|-------|
| `dotnet test` (VSTest or Microsoft.Testing.Platform runner) | Run xUnit tests | With the default xUnit v2.9.x template you get the classic VSTest-based `dotnet test` pipeline — zero extra config needed. |
| xUnit `[Trait]` / test categories | Separate fast unit tests from loopback integration tests | Tag socket-based integration tests (e.g. `[Trait("Category","Integration")]`) so they can be run/filtered independently if some environments restrict binding sockets. |
## Installation
# Create the console/worker project(s) - no extra NuGet packages needed for
# TcpListener/TcpClient/NetworkStream/BinaryPrimitives/ConcurrentDictionary/Channel<T>:
# they are all already in the .NET 8 BCL.
# Test project - default template, xUnit v2.9.x, no manual version pin needed
## Alternatives Considered
| Recommended | Alternative | When to Use Alternative |
|-------------|-------------|--------------------------|
| `TcpListener`/`TcpClient` + `NetworkStream` | Raw `System.Net.Sockets.Socket` (+ `SocketAsyncEventArgs` or `Socket.ReceiveAsync(Memory<byte>)`) | Use raw `Socket` only if you need UDP, custom socket options (e.g. `Socket.NoDelay` tuning beyond the one-liner `TcpClient.NoDelay = true`), or you're optimizing for tens of thousands of concurrent connections where `SocketAsyncEventArgs` avoids per-op allocations. For 3 nodes and a handful of test connections, that complexity has zero payoff and actively hurts "defensibility" — a reviewer will ask "why didn't you just use TcpClient?" |
| `NetworkStream` read/write loop with `ReadExactlyAsync` | `System.IO.Pipelines` (`PipeReader`/`PipeWriter`) | Reach for Pipelines when you're writing a general-purpose, high-throughput protocol parser that must handle partial/combined reads with minimal buffer copying (e.g. a Redis-like server with thousands of connections). For this assignment's scope (length-prefixed binary frames, 3 sockets, loopback), Pipelines adds a non-trivial learning/plumbing cost (`SequenceReader<byte>`, manual `AdvanceTo`) for a problem `ReadExactlyAsync` already solves cleanly. Over-engineering risk here is real — avoid it. |
| `ConcurrentDictionary<string,string>` | `lock` + plain `Dictionary<string,string>` | A plain `Dictionary` behind a single `lock` is equally correct and arguably *more* defensible if you want the simplest possible mental model (one lock, no subtlety about `GetOrAdd` delegate semantics). Prefer `ConcurrentDictionary` as the default because it's the idiomatic .NET answer to "thread-safe cache", but a hand-rolled `lock` is an acceptable, equally simple alternative — don't treat this as a hard rule either way. |
| `Channel<T>` per replica for replication fan-out | `BlockingCollection<T>` / manual `Queue<T>` + `Monitor` | `BlockingCollection` is the pre-async-await (circa .NET 4) producer/consumer primitive; it only exposes blocking (`Take()`) consumption, not `await`-friendly `ReadAsync`. There is no reason to choose it over `Channel<T>` in a .NET 8 codebase — it exists for back-compat. |
| Bounded `Channel<T>` with `FullMode` as an explicit design decision | Unbounded `Channel<T>` | Only use unbounded if you've deliberately decided "a slow/disconnected replica should never cause the primary to apply writes any slower, and I accept unbounded memory growth until I add a cap elsewhere (e.g., drop the replica connection after N missed ACKs)." For a take-home, an explicit bounded channel with a stated `FullMode` is more defensible than "unbounded and I didn't think about it." |
## What NOT to Use
| Avoid | Why | Use Instead |
|-------|-----|-------------|
| `BinaryReader`/`BinaryWriter` directly on `NetworkStream` for the length-prefix/frame header | `BinaryReader.ReadInt32()` etc. have **no async overload** at all — calling them on a `NetworkStream` forces a synchronous, thread-blocking `Read()` underneath your `async` method, which stalls a thread-pool thread while waiting on the network. This silently defeats the entire point of using `async`/`await` for socket I/O and is a classic footgun in C# TCP code. | `Stream.ReadExactlyAsync(Memory<byte>, CancellationToken)` into a small buffer, then decode the length with `BinaryPrimitives.ReadInt32BigEndian`/`LittleEndian` (either endianness is fine since both ends are the same process — just be consistent). |
| Newline- or delimiter-based framing (e.g. treat each `SET key value\n` as one "line") | Values are arbitrary strings; if a value itself can contain the delimiter character, framing breaks. Delimiter scanning is also non-trivial over a stream (a single `ReadAsync` call can return 0, 1, or many "lines" worth of bytes, or a partial line) — you end up re-implementing length-prefixing badly, on top of a buffering problem you didn't need. | Fixed-width length prefix (4-byte `Int32`) + exact-length payload, read with `ReadExactlyAsync`. This is the standard, unambiguous framing approach for custom binary TCP protocols. |
| `BinaryFormatter` (or any `*Formatter`/`SoapFormatter`) for serializing the SET/GET/DEL command or value | `BinaryFormatter` is obsolete, insecure (arbitrary deserialization RCE risk), and is being removed from .NET entirely (marked obsolete with a compile-time warning/error starting in .NET 8, fully removed in .NET 9). It is never the right choice even for a toy project in 2026. | A hand-written binary layout (opcode byte + length-prefixed UTF-8 strings) — simplest, smallest, and fully under your control at this scope. `System.Text.Json` is an acceptable but heavier alternative if you want human-readable payloads for debugging; you still need length-prefix framing around the JSON bytes either way (JSON documents can't be safely concatenated/delimited by newlines without escaping). |
| A one-`Thread`(`new Thread(...)`)-per-connection model with blocking `Stream.Read`/`Write` | Doesn't compose with structured cancellation/shutdown, makes test teardown flaky (lingering foreground/background threads outlive the test), and is the pre-async-await idiom .NET has moved away from. With 3 sockets total this won't "fail" functionally, but it reads as outdated and is harder to unit test deterministically (no `CancellationToken` to unwind cleanly). | `Task`-per-connection using `async`/`await` over `NetworkStream` (`TcpListener.AcceptTcpClientAsync(CancellationToken)` in a loop, each connection handled by an `async Task` that's tracked and awaited/cancelled on shutdown). This is the idiomatic .NET 8 pattern and scales down to tests trivially (just `await` the task, or cancel the token and `await` the cancellation). |
| Concurrent/overlapping writes to the *same* `NetworkStream` from multiple threads/tasks without synchronization | `NetworkStream` (like most `Stream` implementations) is not safe for two concurrent writers — two in-flight `WriteAsync` calls on the same stream can interleave bytes on the wire and corrupt your framing, even though one reader + one writer concurrently is fine. This is an easy mistake if, e.g., a heartbeat and a replication message could both try to write to the same replica socket from different code paths. | Give every socket exactly **one** writer: a dedicated task that drains that socket's `Channel<T>` and is the only code path allowed to call `WriteAsync` on it. Anything that wants to send something on that connection writes to the channel instead of touching the stream. |
| Timing-based (`Thread.Sleep`/`Task.Delay`) synchronization inside tests to "wait for the server to process a message" | Produces flaky tests under CI load or slow machines, and hides real race conditions instead of surfacing them. | `TaskCompletionSource<T>`, `SemaphoreSlim.WaitAsync(timeout)`, or simply `await`-ing the actual async call chain (e.g. awaiting the client's `ReadExactlyAsync` for the server's ACK/response) so the test is driven by real completion signals, with a bounded `CancellationTokenSource` timeout only as a deadlock guard — not as the primary synchronization mechanism. |
## Stack Patterns by Variant
- Use a bounded `Channel<ReplicationMessage>` per replica with `BoundedChannelOptions.FullMode = BoundedChannelFullMode.DropOldest` (or `DropWrite`), capacity e.g. 256–1024.
- Because a disconnected/slow replica then can't block or slow down the primary's client-facing SET/DEL response — the primary writes to its own store and to the channel (non-blocking relative to the client), and a background task per replica drains the channel at whatever pace that replica can sustain.
- Use a bounded `Channel<ReplicationMessage>` per replica with `FullMode = BoundedChannelFullMode.Wait` (the default).
- Because this makes `WriteAsync` to the channel genuinely awaitable backpressure — the producer (the primary's apply path) will itself await until the slow replica's queue drains, which is a real, explicit trade-off (a stuck replica can then stall new primary writes) that you should document as a conscious decision rather than an accident.
- Use a fixed list of `TcpClient` connections from primary → each replica, created once at startup, with simple reconnect-on-failure retry logic (a loop with a short delay) rather than any service-discovery/registration mechanism.
- Because building generic cluster membership/discovery is explicitly out of scope and would be over-building for a fixed, known 3-node topology.
## Version Compatibility
| Package A | Compatible With | Notes |
|-----------|-----------------|-------|
| `Stream.ReadExactlyAsync` | .NET 7.0+ | Available and stable on .NET 8; do not special-case or polyfill it. |
| `System.Threading.Channels` | .NET Core 3.0+ (in-box) | No NuGet package reference needed on .NET 8 — it's part of the shared framework. If targeting .NET Standard/Framework you'd need the `System.Threading.Channels` NuGet package, but that's irrelevant here. |
| xUnit v2.9.x (default `dotnet new xunit` template) | .NET 8.0 SDK | Fully supported, this is the SDK's in-box default — no action needed. |
| xUnit v3 (`xunit.v3.templates`, 4.0.0) | .NET 8.0+ only (drops .NET 5–7) | Not recommended here only because it's an unnecessary dependency/version decision for this scope, not because it's incompatible — it works fine on .NET 8 if you have a specific reason to want it (e.g. `Assert.Skip`/`ValueTask`-based lifetime hooks). |
## Sources
- https://learn.microsoft.com/en-us/dotnet/api/system.io.stream.readexactlyasync?view=net-8.0 — confirmed `ReadExactlyAsync` overloads, .NET 7+ availability, `EndOfStreamException` on short reads (HIGH confidence, official docs)
- https://learn.microsoft.com/en-us/dotnet/api/system.collections.concurrent.concurrentdictionary-2?view=net-8.0 — confirmed thread-safety model and the `GetOrAdd`/`AddOrUpdate` delegate-runs-outside-lock caveat (HIGH confidence, official docs)
- https://learn.microsoft.com/en-us/dotnet/api/system.buffers.binary.binaryprimitives.writeint32bigendian — confirmed `BinaryPrimitives` API shape for length-prefix encoding (HIGH confidence, official docs)
- https://learn.microsoft.com/en-us/dotnet/standard/io/pipelines — confirmed when Pipelines is/isn't worth the complexity vs. plain `Stream` (MEDIUM-HIGH confidence, official docs + corroborating community analysis)
- https://milanjovanovic.tech/blog/backpressure-dotnet and multiple corroborating sources — confirmed bounded `Channel<T>` + `FullMode.Wait` as the standard backpressure mechanism in .NET (MEDIUM confidence, WebSearch-verified across multiple independent sources, consistent with official `System.Threading.Channels` docs)
- NetworkStream concurrency: official API remarks + community discussion (Microsoft Learn `NetworkStream.WriteAsync` docs + narkive/StackOverflow-style threads) — confirmed single-reader/single-writer-at-a-time rule (MEDIUM-HIGH confidence; the "one reader + one writer concurrently is fine, two writers is not" rule is widely corroborated and consistent with `Stream` base-class contract)
- https://startdebugging.net/2026/09/migrate-a-test-project-from-xunit-v2-to-xunit-v3/ and https://learn.microsoft.com/en-us/dotnet/core/tools/dotnet-new-sdk-templates — confirmed the default `dotnet new xunit` template still provisions xUnit v2.9.x and that v3 requires the separate `xunit.v3.templates` package (MEDIUM confidence, WebSearch-verified, dated 2026)
- `BinaryFormatter` obsoletion: general .NET 8/9 knowledge, consistent with Microsoft's published obsoletion/removal plan for `BinaryFormatter` (MEDIUM confidence — not re-verified against a dedicated fetch this session, but a well-established, non-controversial fact about the .NET 8+ timeline)
<!-- GSD:stack-end -->

<!-- GSD:conventions-start source:CONVENTIONS.md -->
## Conventions

Conventions not yet established. Will populate as patterns emerge during development.
<!-- GSD:conventions-end -->

<!-- GSD:architecture-start source:ARCHITECTURE.md -->
## Architecture

Architecture not yet mapped. Follow existing patterns found in the codebase.
<!-- GSD:architecture-end -->

<!-- GSD:skills-start source:skills/ -->
## Project Skills

No project skills found. Add skills to any of: `.claude/skills/`, `.agents/skills/`, `.cursor/skills/`, `.github/skills/`, or `.codex/skills/` with a `SKILL.md` index file.
<!-- GSD:skills-end -->

<!-- GSD:workflow-start source:GSD defaults -->
## GSD Workflow Enforcement

Before using Edit, Write, or other file-changing tools, start work through a GSD command so planning artifacts and execution context stay in sync.

Use these entry points:
- `/gsd-quick` for small fixes, doc updates, and ad-hoc tasks
- `/gsd-debug` for investigation and bug fixing
- `/gsd-execute-phase` for planned phase work

Do not make direct repo edits outside a GSD workflow unless the user explicitly asks to bypass it.
<!-- GSD:workflow-end -->



<!-- GSD:profile-start -->
## Developer Profile

> Profile not yet configured. Run `/gsd-profile-user` to generate your developer profile.
> This section is managed by `generate-claude-profile` -- do not edit manually.
<!-- GSD:profile-end -->
