using System.Runtime.Versioning;

// The producer transport uses Windows-only named MMFs (Local\ names + MemoryMappedFileRights).
// Declaring the whole assembly Windows-only satisfies CA1416 on the net10.0 TFM, so this project stays
// net10.0 rather than net10.0-windows.
[assembly: SupportedOSPlatform("windows")]