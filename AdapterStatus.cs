namespace Tanuden.Rudolf.Adapters.SharedMemory;

/// <summary>
///     Diagnostic snapshot of the bridge reader, surfaced through
///     <see cref="RudolfAdapter.GetAdapterExtensions" /> under the <c>bridgeStatus</c> key. Analogous to
///     the TrainCrew adapter's <c>ApiStatus</c>.
/// </summary>
public sealed class AdapterStatus
{
    /// <summary>True when the frame MMF is open (mapped).</summary>
    public bool FrameConnected { get; init; }

    /// <summary>True when the profile MMF is open (mapped).</summary>
    public bool ProfileConnected { get; init; }

    /// <summary>Latest accepted frame generation, or 0 if none yet.</summary>
    public ulong LastFrameGeneration { get; init; }

    /// <summary>Milliseconds since the frame generation last advanced; null if no frame ever read.</summary>
    public double? LastFrameAgeMs { get; init; }

    /// <summary>Count of <see cref="Tanuden.Rudolf.Input.Command" />s dropped by the output-only bridge.</summary>
    public long IgnoredCommandCount { get; init; }

    /// <summary>Most recent open/read error message; null when healthy.</summary>
    public string? LastError { get; init; }
}