using System.IO.MemoryMappedFiles;

namespace Tanuden.Rudolf.Adapters.SharedMemory.Internal;

/// <summary>
///     One reader-side channel over a single producer MMF (profile or frame). Owns the
///     memory-mapped file + view, performs the lock-free seqlock read, and tracks liveness via the
///     generation counter's last advance.
///     <para>
///         Not thread-safe: a single consumer poll thread is assumed (matching the host's loop). If the
///         host ever polls from multiple threads, callers must serialise access to a channel.
///     </para>
/// </summary>
internal sealed class MmfChannel : IDisposable
{
    private readonly string _name;
    private long _lastAdvanceUtcTicks; // wall-clock of the last generation advance; 0 = never

    private MemoryMappedFile? _mmf;
    private MemoryMappedViewAccessor? _view;

    public MmfChannel(string name)
    {
        _name = name;
    }

    /// <summary>True once the MMF exists and a view is mapped.</summary>
    public bool IsOpen => _view != null;

    /// <summary>The most recent stable generation accepted, or 0 if none yet.</summary>
    public ulong LastGeneration { get; private set; }

    /// <summary>
    ///     Message from the most recent failed <see cref="MemoryMappedFile.OpenExisting(string)" />, or null when
    ///     healthy.
    /// </summary>
    public string? LastError { get; private set; }

    /// <summary>Wall-clock of the last generation advance, or null if the channel never produced a frame.</summary>
    public DateTimeOffset? LastAdvanceUtc =>
        _lastAdvanceUtcTicks == 0 ? null : new DateTimeOffset(_lastAdvanceUtcTicks, TimeSpan.Zero);

    public void Dispose()
    {
        Close();
    }

    /// <summary>
    ///     True when the channel is open and the generation has advanced within <paramref name="timeoutMs" />.
    ///     Because the kernel keeps the mapping alive while we hold a handle (even after the producer
    ///     exits), a time-based check is the only reliable signal that the writer is still running.
    /// </summary>
    public bool IsLive(long timeoutMs)
    {
        if (_view == null || _lastAdvanceUtcTicks == 0) return false;
        var elapsedTicks = DateTimeOffset.UtcNow.Ticks - _lastAdvanceUtcTicks;
        return elapsedTicks <= timeoutMs * TimeSpan.TicksPerMillisecond;
    }

    /// <summary>
    ///     Lazy open. Tolerates "producer not running yet" (<see cref="MemoryMappedFile.OpenExisting(string)" />
    ///     throws <see cref="System.IO.FileNotFoundException" /> until the writer creates the MMF); the next
    ///     call retries. Returns true once a read-only view is mapped.
    /// </summary>
    public bool EnsureOpen()
    {
        if (_view != null) return true;

        try
        {
            _mmf = MemoryMappedFile.OpenExisting(_name, MemoryMappedFileRights.Read);
            _view = _mmf.CreateViewAccessor(0, BridgeConstants.MmfCapacityBytes, MemoryMappedFileAccess.Read);
            LastError = null;
            return true;
        }
        catch (Exception ex)
        {
            LastError = ex.Message;
            Close();
            return false;
        }
    }

    /// <summary>
    ///     Seqlock read. On a fresh, consistent frame sets <paramref name="payload" /> to the UTF-8 JSON and
    ///     <paramref name="changed" /> to true. When the generation is unchanged since the last read, returns
    ///     true with <paramref name="payload" /> null and <paramref name="changed" /> false (still connected,
    ///     nothing new). Returns false when the channel can't be opened or a stable read couldn't be obtained
    ///     within the bounded retries.
    /// </summary>
    public bool TryReadFramed(out byte[]? payload, out bool changed)
    {
        payload = null;
        changed = false;

        if (!EnsureOpen()) return false;
        var view = _view!;

        // Read helpers carry the memory barriers so the loop body below is pure control flow. The barrier
        // after reading the generation prevents the payload read from being reordered ahead of it.
        ulong ReadGeneration()
        {
            view.Read(BridgeConstants.GenerationOffset, out ulong gen);
            Thread.MemoryBarrier();
            return gen;
        }

        // Returns null on an implausible length (garbage seen mid-write) so the caller retries rather than
        // allocating/over-reading on a torn frame. The genB recheck below is the primary torn-read guard.
        byte[]? ReadPayload()
        {
            view.Read(BridgeConstants.LengthOffset, out uint length);
            if (length == 0 || length > BridgeConstants.MmfCapacityBytes - BridgeConstants.HeaderBytes)
                return null;

            var buffer = new byte[length];
            view.ReadArray(BridgeConstants.PayloadOffset, buffer, 0, (int)length);
            Thread.MemoryBarrier();
            return buffer;
        }

        // Marks a confirmed generation advance — this timestamp drives IsLive().
        void RecordAdvance(ulong stableGeneration)
        {
            LastGeneration = stableGeneration;
            _lastAdvanceUtcTicks = DateTimeOffset.UtcNow.Ticks;
        }

        // Bounded seqlock read. The producer's generation is ODD while a write is in progress and EVEN +
        // monotonically increasing once stable, so a matching even genA/genB straddling the payload read
        // proves the payload was not concurrently rewritten.
        //
        // Retry policy: capped at maxRetries. Too few drops a frame under a benign torn read at the producer's
        // 20 Hz cadence; an unbounded spin risks livelock if a writer wedges mid-frame. 16 gives ample margin
        // for a single in-flight write (the writer touches the MMF for microseconds) without spinning forever.
        const int maxRetries = 16;
        for (var attempt = 0; attempt < maxRetries; attempt++)
        {
            var genA = ReadGeneration();
            if ((genA & 1) != 0) continue; // odd: writer mid-frame

            if (genA == LastGeneration)
                return true; // nothing newer than what the caller already has; payload null, changed false

            var candidate = ReadPayload();
            if (candidate == null) continue; // implausible length: torn read, retry

            var genB = ReadGeneration();
            if (genA != genB) continue; // generation moved across the read: torn, retry

            RecordAdvance(genA);
            payload = candidate;
            changed = true;
            return true;
        }

        // Retries exhausted: the writer appears wedged mid-frame. Keep the last accepted state and report
        // "no stable read" rather than handing back a torn document.
        return false;
    }

    private void Close()
    {
        _view?.Dispose();
        _mmf?.Dispose();
        _view = null;
        _mmf = null;
    }
}