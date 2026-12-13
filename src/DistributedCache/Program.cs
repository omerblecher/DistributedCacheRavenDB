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

var shutdown = new TaskCompletionSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    shutdown.TrySetResult();
};

await shutdown.Task;

var timeout = TimeSpan.FromSeconds(2);
await Task.WhenAll(
    primary.StopAsync(timeout),
    replicaB.StopAsync(timeout),
    replicaC.StopAsync(timeout));
