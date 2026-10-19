namespace Tanuden.Rudolf.Adapters.SharedMemory.Internal;

internal static class BridgeConstants
{
    public const long MmfCapacityBytes = 1024 * 1024 * 2;

    /// <summary>Framing header size: <c>uint64</c> generation @0, <c>uint32</c> payload length @8.</summary>
    public const int HeaderBytes = 12;

    /// <summary>Offset of the <c>uint64</c> generation counter (odd = write in progress, even = stable).</summary>
    public const long GenerationOffset = 0;

    /// <summary>Offset of the <c>uint32</c> payload length.</summary>
    public const long LengthOffset = 8;

    public const long PayloadOffset = HeaderBytes;

    public const long StalenessTimeoutMs = 2000;
}