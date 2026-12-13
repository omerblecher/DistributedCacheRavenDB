namespace DistributedCache.Networking;

/// <summary>
/// Fixed, named loopback TCP ports per node role (D-20) -- not ephemeral/OS-assigned port 0.
/// Two reasons these are fixed constants rather than dynamically chosen: (a) Phase 3's Primary
/// dials <see cref="ReplicaB"/>/<see cref="ReplicaC"/> directly when it opens its two outgoing
/// replica connections, so the Primary must know these values at compile time, not discover
/// them; and (b) tests bind these same ports to stand up the 3-node cluster, which is exactly
/// why D-21 serializes every socket test class into one non-parallel xUnit collection --
/// concurrently-running test classes binding the same fixed ports would collide with
/// <c>AddressInUse</c> otherwise.
/// </summary>
public static class NodePorts
{
    public const int Primary = 15001;
    public const int ReplicaB = 15002;
    public const int ReplicaC = 15003;
}
