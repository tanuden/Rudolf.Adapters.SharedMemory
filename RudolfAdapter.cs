using System.Text.Json;
using Tanuden.Rudolf.Adapters.SharedMemory.Internal;
using Tanuden.Rudolf.Input;
using Tanuden.Rudolf.Json;

namespace Tanuden.Rudolf.Adapters.SharedMemory;

/// <summary>
///     Reader half of the MMF transport: hands back the Rudolf documents a paired producer bridge
///     publishes. The bridge performs all sim -> Rudolf translation and writes finished
///     <see cref="OutputDataFrame" /> / <see cref="SimulatorProfile" /> JSON; this class is the reader
///     side of that IPC.
///     <para>
///         Reads are on-demand with a generation cache: each call does a lock-free seqlock read and
///         re-deserialises only when the producer's generation counter advances. Liveness is time-based
///         (the mapping outlives the game while we hold a handle), so <see cref="IsReady" /> tracks
///         recent producer activity, not just whether the file is open.
///     </para>
///     <para>Single consumer poll thread assumed; see <see cref="MmfChannel" />.</para>
/// </summary>
public sealed class RudolfAdapter : IRudolfAdapter
{
    private readonly MmfChannel _frameChannel;
    private readonly MmfChannel _profileChannel;

    private OutputDataFrame? _cachedFrame;
    private SimulatorProfile? _cachedProfile;
    private bool _haveScenarioBaseline;
    private long _ignoredCommandCount;
    private string? _lastDeserializeError;
    private string? _lastDiagramName;
    private double _lastElapsed;

    // Scenario identity is owned here, not taken from the producer. Since the game is unable to produce this.
    private string _scenarioId = Guid.NewGuid().ToString();

    /// <summary>
    ///     Binds the adapter to an explicit pair of producer MMFs. Names must match the producer's exactly,
    ///     including any <c>Local\</c> scope prefix.
    /// </summary>
    public RudolfAdapter(string frameMmfName, string profileMmfName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(frameMmfName);
        ArgumentException.ThrowIfNullOrWhiteSpace(profileMmfName);
        _frameChannel = new MmfChannel(frameMmfName);
        _profileChannel = new MmfChannel(profileMmfName);
    }

    /// <inheritdoc />
    public bool IsReady => _frameChannel.IsLive(BridgeConstants.StalenessTimeoutMs);

    /// <inheritdoc />
    public void Start(CancellationToken ct = default)
    {
        _frameChannel.EnsureOpen();
        _profileChannel.EnsureOpen();
    }

    /// <inheritdoc />
    public OutputDataFrame? GetCurrentFrame()
    {
        if (_frameChannel.TryReadFramed(out var payload, out var changed) && changed && payload != null)
        {
            var frame = Deserialize<OutputDataFrame>(payload);
            if (frame != null)
            {
                frame.ScenarioId = ResolveScenarioId(frame); // override the bridge's id with our run-derived one
                _cachedFrame = frame;
            }
        }

        return _frameChannel.IsLive(BridgeConstants.StalenessTimeoutMs) ? _cachedFrame : null;
    }

    /// <inheritdoc />
    public SimulatorProfile? GetProfile()
    {
        if (_profileChannel.TryReadFramed(out var payload, out var changed) && changed && payload != null)
            _cachedProfile = Deserialize<SimulatorProfile>(payload) ?? _cachedProfile;

        if (_cachedProfile != null) _cachedProfile.ScenarioId = _scenarioId;

        // The profile is written once per scenario, so its generation rarely advances. Gate on the frame
        // channel's liveness instead, or a closed scenario would keep reporting a stale profile.
        return _frameChannel.IsLive(BridgeConstants.StalenessTimeoutMs) ? _cachedProfile : null;
    }

    /// <inheritdoc />
    public void Dispatch(Command command)
    {
        // Input commands are not supported.
        Interlocked.Increment(ref _ignoredCommandCount);
    }

    /// <inheritdoc />
    public IReadOnlyDictionary<string, JsonElement> GetAdapterExtensions()
    {
        var lastAdvance = _frameChannel.LastAdvanceUtc;
        var status = new AdapterStatus
        {
            FrameConnected = _frameChannel.IsOpen,
            ProfileConnected = _profileChannel.IsOpen,
            LastFrameGeneration = _frameChannel.LastGeneration,
            LastFrameAgeMs = lastAdvance is { } t ? (DateTimeOffset.UtcNow - t).TotalMilliseconds : null,
            IgnoredCommandCount = Interlocked.Read(ref _ignoredCommandCount),
            LastError = _frameChannel.LastError ?? _profileChannel.LastError ?? _lastDeserializeError
        };

        return new Dictionary<string, JsonElement>
        {
            ["bridgeStatus"] = JsonSerializer.SerializeToElement(status, RudolfJson.Options)
        };
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _frameChannel.Dispose();
        _profileChannel.Dispose();
    }

    private string ResolveScenarioId(OutputDataFrame frame)
    {
        var elapsed = frame.Time?.Elapsed ?? 0.0;
        var diagram = frame.Diagram?.TrainNumber;

        if (_haveScenarioBaseline &&
            (elapsed < _lastElapsed || !string.Equals(diagram, _lastDiagramName, StringComparison.Ordinal)))
            _scenarioId = Guid.NewGuid().ToString();

        _haveScenarioBaseline = true;
        _lastElapsed = elapsed;
        _lastDiagramName = diagram;
        return _scenarioId;
    }

    private T? Deserialize<T>(byte[] utf8Json)
    {
        try
        {
            _lastDeserializeError = null;
            return JsonSerializer.Deserialize<T>(utf8Json, RudolfJson.Options);
        }
        catch (JsonException ex)
        {
            // Keep the last good cached value rather than throwing into the host's poll loop.
            _lastDeserializeError = ex.Message;
            return default;
        }
    }
}