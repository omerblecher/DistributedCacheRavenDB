# Distributed Cache (RavenDB Home Assignment)

A 3-node primary-replica in-memory cache system over raw TCP, built in C#/.NET 8. One Primary
node (Node A) accepts all writes (`SET`, `DEL`) and replicates them to two Replica nodes (Node B,
Node C) over persistent TCP streams; any of the three nodes serves `GET` from its own local
in-memory store. All three nodes run in a single process over loopback (127.0.0.1), an explicitly
sanctioned shortcut in the assignment. See `DESIGN.md` for the design decisions and stated
guarantees.

## Prerequisites

- .NET 8 SDK (LTS)

Verify it is installed:

```bash
dotnet --version
```

Expected output starts with `8.`. No other prerequisite exists — no database, no container
runtime, no NuGet feed configuration; every dependency is in the .NET 8 BCL plus the default
xUnit test packages.

## Build

```bash
git clone https://github.com/omerblecher/DistributedCacheRavenDB.git
cd DistributedCacheRavenDB
dotnet build
```

`dotnet build` is run from the repository root and resolves `DistributedCache.sln`, which
contains both `src/DistributedCache/DistributedCache.csproj` and
`tests/DistributedCache.Tests/DistributedCache.Tests.csproj` — no project path argument or
additional flag is needed.

## Run the tests

```bash
dotnet test
```

Two things worth knowing before you run this:

- The integration tests bind fixed loopback ports 15001, 15002 and 15003, so those ports must
  be free and two `dotnet test` runs must not overlap. `tests/DistributedCache.Tests/NodeClusterCollection.cs`
  serializes the socket test classes inside a single run for exactly this reason.
- The socket-backed tests carry `[Trait("Category", "Integration")]`. If binding sockets is
  restricted in your environment, run only the pure unit tests with:

```bash
dotnet test --filter "Category!=Integration"
```

## Project layout

- `src/DistributedCache/` — the cache implementation: protocol framing, in-memory store, node listener, replication sender, client.
- `tests/DistributedCache.Tests/` — the xUnit suite, including the integration tests that run over real loopback sockets.
- `DESIGN.md` — design decisions, stated guarantees, what was left out.
- `README.md` — this file.
