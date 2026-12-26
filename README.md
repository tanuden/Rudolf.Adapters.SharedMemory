# Rudolf.Adapters.SharedMemory

**English** | [日本語](./README.ja.md)

A [Rudolf](https://github.com/haruyukitanuki/rudolf) adapter to read Memory-mapped files (MMF).

It reads live train state from a paired producer process and hands it back as Rudolf documents
(`SimulatorProfile`, `OutputDataFrame`). Input is not supported: `Dispatch()` counts and drops every
command.

This adapter reads telemetry data out of any MMF file you point it at and implements `IRudolfAdapter`, so consumers program against the Rudolf contract. The MMF file must be [formatted in a certain way](#specifications-for-the-memory-mapped-file).

Only telemetry data is available for retrieval. Sending input commands is not supported.

This is the same adapter that is used by the Tanuden Console as is.

```mermaid
flowchart LR
    G["Game\n(either a Bridge or a game itself that renders official Rudolf support)"]
    F["OutputDataFrame MMF (2 MiB)"]
    P["Profile MMF (2 MiB)"]
    A["Rudolf.Adapters.SharedMemory"]
    C["Consumer/HMI"]

    G -->|"writes"| F
    G -->|"writes"| P
    F -->|"read-only"| A
    P -->|"read-only"| A
    A -->|"IRudolfAdapter"| C
```

## About Rudolf

This is a consumer adapter. The wire format itself (the spec and the type packages) lives in the
[main repository](https://github.com/haruyukitanuki/rudolf).

Start there for the schema, the `SimulatorProfile`/`OutputDataFrame` document
shapes, and the list of other available adapters.

This reader accepts Rudolf 2.x documents (`schemaVersion` major version 2). It rejects documents with other schema versions, a missing `schemaVersion`, or a non-string `schemaVersion`. When a document's schema version is rejected, the affected getter returns `null` and the mismatch is reported in `bridgeStatus.lastError`.

## Installation

Reference the [.nupkg](https://github.com/tanuden/Rudolf.Adapters.SharedMemory/releases) from Releases.

## Usage

Construct the adapter, `Start()` it once, then poll `GetProfile()`/`GetCurrentFrame()` each frame and `Dispatch()` commands as needed. It implements `IDisposable`.

```csharp
using Tanuden.Rudolf;
using Tanuden.Rudolf.Adapters.SharedMemory;
using Tanuden.Rudolf.Input;

internal static class Program
{
    private static void Main()
    {
        // Names must match the producer's MMFs exactly, including any Local\ prefix.
        IRudolfAdapter adapter = new RudolfAdapter(
            "Local\\ExampleGame.OutputDataFrame",
            "Local\\ExampleGame.SimulatorProfile");
        adapter.Start();

        // Both getters return null while the producer is silent or the channel is stale.
        if (adapter.IsReady)
        {
            SimulatorProfile? profile = adapter.GetProfile();
            OutputDataFrame? frame = adapter.GetCurrentFrame();

            // Dispatch is part of the IRudolfAdapter contract, but this transport is read-only:
            // commands are counted and dropped, never delivered.
            adapter.Dispatch(new SetNotchCommand { Value = SetNotchCommand.EB });
        }

        adapter.Dispose();
    }
}
```

Under Rudolf 2.0, `-1` can mean a holding-brake position and is not an emergency command; use `SetNotchCommand.EB` instead.

## Specifications for the Memory-mapped file

The adapter reads two memory-mapped files: one carries the `SimulatorProfile`, the other the `OutputDataFrame`. You name both in the constructor, and the names must match the producer's `MemoryMappedFile` creation call exactly, including any `Local\` prefix. 

The producer creates the files and does all writing. The adapter opens them read-only and never creates them itself.

### File layout

Each file is a flat 2 MiB (2,097,152 bytes) region. The adapter maps the whole region read-only, so the producer must create each file with at least this capacity. Integers are little-endian.

| Offset | Size                  | Field                                                                      |
| ------ | --------------------- | -------------------------------------------------------------------------- |
| 0      | 8 bytes               | `uint64` generation counter (odd = write in progress, even = stable)       |
| 8      | 4 bytes               | `uint32` payload length                                                    |
| 12     | up to 2,097,140 bytes | UTF-8 JSON payload: a Rudolf document serialized with `RudolfJson.Options` |

### Write protocol

Publishing an update takes three steps:

1. Increment the generation to an odd value.
2. Write the payload length, then the payload.
3. Increment the generation again to the next even value.

A reader that sees an odd generation, or a generation that changes between two reads, treats the attempt as torn and retries. Only one writer may touch a file. Payloads longer than 2,097,140 bytes are rejected, as are zero lengths.

### Liveness

A channel goes stale once its generation has not advanced for 2000 ms, and `GetProfile()` / `GetCurrentFrame()` return null from then on. Publish on a steady cadence to keep `IsReady` true; the paired Minatogawa bridge flushes about every 50 ms.

## Open Source @ Tanuden

Rudolf.Adapters.SharedMemory is Open Source Software (OSS), licensed under Apache 2.0. You may freely distribute, use and modify code provided to you in repository in accordance with it.

A copy of the license can be found at the root of the repository.

## Support

[Tanuden Discord Server](https://go.tanu.ch/tanuden-discord)

**(c) 2026, Tanukigawa Railway**
