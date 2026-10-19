using System.Text.Json;
using Tanuden.Rudolf.Adapters.SharedMemory.Internal;
using Tanuden.Rudolf.Input;
using Tanuden.Rudolf.Json;

namespace Tanuden.Rudolf.Adapters.SharedMemory;

/// <summary>
///     Reads Rudolf documents from whichever producer publishes them through this MMF framing and exposes
///     them as Rudolf documents. The paired bridge performs all sim -> Rudolf translation and writes
///     finished <see cref="OutputDataFrame" /> / <see cref="SimulatorProfile" /> JSON; this adapter is
///     purely the reader side of that IPC.
///     <para>
///         Reads are on-demand with a generation cache: each call does a lock-free seqlock read and only
///         re-deserialises when the producer's generation counter advances. Liveness is time-based (the
///         mapping outlives the game while we hold a handle), so <see cref="IsReady" /> reflects whether
///         the generation has advanced recently rather than merely whether the file is open.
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

    // Scenario identity is owned here (like the TrainCrew adapter), not taken from the producer: a fresh
    // id is minted whenever the observed run resets, i.e. sim time runs backwards (scenario restarted) or
    // the diagram number changes (a different service loaded). The id the producer stamps is overridden so
    // the host gets one stable key per logical run and re-emits the profile on each transition.
    private string _scenarioId = Guid.NewGuid().ToString();

    /// <summary>
    ///     Binds the adapter to an explicit pair of producer MMFs. Names must match the paired writer
    ///     verbatim, including any <c>Local\</c> scope prefix.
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
        // On-demand model: no background loop. Attempt an eager open so the first poll is warm, but tolerate
        // the bridge not running yet — each Get* call lazily retries the open.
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

        // Stamp the adapter-owned scenario id so the profile always matches the frames' id (the bridge's own
        // id is overridden in GetCurrentFrame, which the host calls first each tick, so _scenarioId is current).
        if (_cachedProfile != null) _cachedProfile.ScenarioId = _scenarioId;

        // The profile is written once per scenario, so its generation rarely advances; gate it on the frame
        // channel's liveness so a closed scenario doesn't keep reporting a stale profile.
        return _frameChannel.IsLive(BridgeConstants.StalenessTimeoutMs) ? _cachedProfile : null;
    }

    /// <inheritdoc />
    public void Dispatch(Command command)
    {
        // The paired bridge is output-only in v1.0 (no input MMF), so commands cannot reach the sim. This
        // no-op is intentional; we count drops for diagnostics rather than silently ignoring them. When the
        // bridge grows an input channel, this is where the command would be framed and written back.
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

    // Mints a new scenario id when the run resets: sim time runs backwards (restart) or the diagram number
    // changes (different service). Mirrors the TrainCrew adapter's diaName-keyed rotation.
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