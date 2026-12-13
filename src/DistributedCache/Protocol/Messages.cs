using System.Text.Json;
using System.Text.Json.Serialization;

namespace DistributedCache.Protocol;

/// <summary>
/// The three operations this cache supports. Shared by both client-facing requests
/// and primary-to-replica replication ops (PROTO-02, D-01) -- there is no separate
/// replication-op enum.
/// </summary>
public enum Op
{
    Set,
    Del,
    Get
}

/// <summary>
/// Outcome of a request, reported back to the caller in a <see cref="CacheResponse"/>.
/// </summary>
public enum ResponseStatus
{
    Ok,
    NotFound,
    NotCaughtUp,
    Error,

    // D-14: additive -- appended last so existing ordinals stay stable. Returned by a Replica
    // for a Set/Del request: this node does not accept writes, retry the same request against
    // the Primary. The connection stays open; this is not a fatal error for the connection.
    NotPrimary
}

/// <summary>
/// The ONE shared message schema for both client-facing traffic and primary-to-replica
/// replication (PROTO-02, D-01). Do not add a second request/replication type -- every
/// future phase (including Phase 4's Hello{lastAppliedSeq} handshake) expresses itself
/// as a value on this same record.
///
/// <para>
/// <b>Seq is dual-purpose (D-02):</b> on a <see cref="Op.Set"/>/<see cref="Op.Del"/> request
/// sent by a client, <c>Seq</c> is ignored -- the Primary assigns the real sequence number
/// when it applies the write locally. When this same record is replicated from the Primary
/// to a Replica, <c>Seq</c> carries that already-assigned sequence number. On a
/// <see cref="Op.Get"/> request, <c>Seq</c> carries the client's own last-written sequence
/// number, acting as the read-token for the read-your-writes guarantee (RYW-01/RYW-02) --
/// it is never a separate "ReadToken" field.
/// </para>
/// <para>
/// <b>Value is null for Del and Get (D-03):</b> a plain convention, not a special case in
/// the schema shape. For <see cref="Op.Del"/> specifically, null is the tombstone marker
/// (see the Store's D-11), not "absence to be dropped."
/// </para>
/// <para>
/// <b>RequestId (D-04)</b> is the correlation id, distinct from <c>Seq</c>, so a single
/// connection can support multiple in-flight requests (pipelining) instead of strictly
/// one-at-a-time request/response.
/// </para>
/// </summary>
public sealed record CacheRequest(Op Op, string Key, string? Value, long Seq, long RequestId);

/// <summary>
/// Reply to a <see cref="CacheRequest"/>. A deliberate second type (D-01): requests and
/// responses are distinct but related, not one overloaded schema.
/// </summary>
public sealed record CacheResponse(ResponseStatus Status, string? Value, long Seq, long RequestId);

/// <summary>
/// One shared, process-wide <see cref="JsonSerializerOptions"/> instance for all wire
/// traffic. System.Text.Json caches serialization metadata per options instance, so
/// constructing fresh options per message would silently add per-message reflection cost
/// on every frame -- <see cref="DistributedCache.Protocol.MessageFraming"/> is the only
/// consumer and always uses this instance.
/// </summary>
public static class ProtocolJson
{
    public static readonly JsonSerializerOptions Options = new()
    {
        Converters = { new JsonStringEnumConverter() },
        WriteIndented = false
    };
}
