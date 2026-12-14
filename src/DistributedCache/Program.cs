using DistributedCache.Networking;
using DistributedCache.Storage;

// 3-node in-process bootstrap: one Primary (Node A), two Replicas (Node B, Node C), each with
// its own KeyValueStore (never shared) on the fixed loopback ports from NodePorts (D-20).
var primary = new NodeServer(isPrimary: true, new KeyValueStore(), NodePorts.Primary);
var replicaB = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaB);
var replicaC = new NodeServer(isPrimary: false, new KeyValueStore(), NodePorts.ReplicaC);

primary.Start();
replicaB.Start();
replicaC.Start();

Console.WriteLine($"Primary  listening on 127.0.0.1:{primary.Port}");
Console.WriteLine($"ReplicaB listening on 127.0.0.1:{replicaB.Port}");
Console.WriteLine($"ReplicaC listening on 127.0.0.1:{replicaC.Port}");

using var cts = new CancellationTokenSource();

// Only the Primary creates ReplicationSenders (D-22: no reconnect loop, no replica-initiated
// connection in this phase; Phase 4's CONV-01 handshake is where a replica first speaks first).
// Both senders follow the Primary's own KeyValueStore -- its op log is what they replicate from.
var senderToB = new ReplicationSender(primary.Store, "ReplicaB");
var senderToC = new ReplicationSender(primary.Store, "ReplicaC");

await senderToB.StartAsync(NodePorts.ReplicaB, cts.Token);
await senderToC.StartAsync(NodePorts.ReplicaC, cts.Token);

Console.WriteLine($"Primary -> ReplicaB replication connected (channel capacity {ReplicationSender.ChannelCapacity})");
Console.WriteLine($"Primary -> ReplicaC replication connected (channel capacity {ReplicationSender.ChannelCapacity})");

var shutdown = new TaskCompletionSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    shutdown.TrySetResult();
};

await shutdown.Task;

cts.Cancel();
await senderToB.DisposeAsync();
await senderToC.DisposeAsync();

var timeout = TimeSpan.FromSeconds(2);
await Task.WhenAll(
    primary.StopAsync(timeout),
    replicaB.StopAsync(timeout),
    replicaC.StopAsync(timeout));
