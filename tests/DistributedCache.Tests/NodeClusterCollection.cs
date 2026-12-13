namespace DistributedCache.Tests;

/// <summary>
/// Marker type for the xUnit collection that serializes every socket/integration test class in
/// this phase and beyond (D-21). Every such test class binds the same fixed loopback ports
/// (<c>NodePorts.Primary</c>/<c>ReplicaB</c>/<c>ReplicaC</c>) -- without this, xUnit's default
/// parallel-by-class execution would let two such classes run concurrently and collide with
/// <c>AddressInUse</c> on those shared ports. Every socket/integration test class in Phase 2 and
/// later must carry <c>[Collection("NodeCluster")]</c>.
/// </summary>
[CollectionDefinition("NodeCluster", DisableParallelization = true)]
public class NodeClusterCollection
{
}
