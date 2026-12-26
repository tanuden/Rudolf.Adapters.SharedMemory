# Rudolf.Adapters.SharedMemory

[English](./README.md) | **日本語**

メモリマップドファイル（MMF）を読み取るための[Rudolf](https://github.com/haruyukitanuki/rudolf)アダプターです。

対となるプロデューサープロセスからリアルタイムの列車状態を読み取り、Rudolfドキュメント（`SimulatorProfile`、`OutputDataFrame`）として返します。入力はサポートしていません。`Dispatch()`はすべてのコマンドをカウントして破棄します。

このアダプターは、指定した任意のMMFファイルからテレメトリデータを読み取り、`IRudolfAdapter`を実装しているため、利用側はRudolfの契約（インターフェース）に対してプログラミングできます。MMFファイルは[特定のフォーマット](#メモリマップドファイルの仕様)である必要があります。

取得できるのはテレメトリデータのみです。入力コマンドの送出はサポートされていません。

これは、タヌ電コンソールで使用されているものと同一のアダプターです。

```mermaid
flowchart LR
    G["ゲーム\n（Bridgeか、Rudolf公式サポートを実装したゲーム本体）"]
    F["OutputDataFrame MMF (2 MiB)"]
    P["Profile MMF (2 MiB)"]
    A["Rudolf.Adapters.SharedMemory"]
    C["コンシューマー / HMI"]

    G -->|"書き込み"| F
    G -->|"書き込み"| P
    F -->|"読み取り専用"| A
    P -->|"読み取り専用"| A
    A -->|"IRudolfAdapter"| C
```

## Rudolfについて

これはコンシューマー（消費側）アダプターです。ワイヤーフォーマット自体（仕様および型パッケージ）は[メインリポジトリ](https://github.com/haruyukitanuki/rudolf)にあります。

スキーマ、`SimulatorProfile`/`OutputDataFrame`の各ドキュメント構造、そして他に利用可能なアダプターの一覧については、そちらをご覧ください。

このアダプターはRudolf 2.xドキュメント（`schemaVersion`のメジャーバージョンが2）を受け入れます。他のスキーマバージョン、`schemaVersion`が欠落しているドキュメント、または`schemaVersion`が文字列でないドキュメントは拒否されます。ドキュメントの`schemaVersion`が拒否された場合、該当するゲッターは`null`を返し、不一致は`bridgeStatus.lastError`に報告されます。

## インストール

リリースの[.nupkg](https://github.com/tanuden/Rudolf.Adapters.SharedMemory/releases)を参照してください。

## 使い方

アダプターを生成し、一度だけ`Start()`を呼び出します。その後、フレームごとに`GetProfile()`/`GetCurrentFrame()`をポーリングし、必要に応じて`Dispatch()`でコマンドを送出します。`IDisposable`を実装しています。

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

サンプルでは非常コマンドに`SetNotchCommand.EB`を使用しています。Rudolf 2.0では`-1`が抑速ブレーキ位置を意味する場合があり、非常コマンドではないためです。

## メモリマップドファイルの仕様

このアダプターは2つのメモリマップドファイルを読み取ります。一方は`SimulatorProfile`、もう一方は`OutputDataFrame`を格納します。両方の名前はコンストラクターで指定し、`Local\`プレフィックスを含め、プロデューサーの`MemoryMappedFile`作成時の名前と完全に一致している必要があります。

プロデューサーがファイルを作成してすべての書き込みを行います。アダプターはファイルを読み取り専用で開くのみで、自身では作成しません。

### ファイルレイアウト

各ファイルはフラットな2 MiB（2,097,152バイト）の領域です。アダプターはリージョン全体を読み取り専用でマップするため、プロデューサーは各ファイルを少なくともこの容量で作成する必要があります。整数はリトルエンディアンです。

| オフセット | サイズ                   | フィールド                                                                                    |
| ---------- | ----------------------- | --------------------------------------------------------------------------------------------- |
| 0          | 8バイト                 | `uint64` ジェネレーションカウンター（奇数 = 書き込み中、偶数 = 安定）                         |
| 8          | 4バイト                 | `uint32` ペイロード長                                                                         |
| 12         | 最大2,097,140バイト     | UTF-8 JSONペイロード：`RudolfJson.Options`でシリアライズされたRudolfドキュメント               |

### 書き込みプロトコル

更新の公開は3つのステップで行います：

1. ジェネレーションを奇数値にインクリメントする。
2. ペイロード長、続いてペイロードを書き込む。
3. ジェネレーションを再度インクリメントして次の偶数値にする。

奇数のジェネレーションを検出した読み取り側、または2回の読み取り間でジェネレーションが変化した読み取り側は、そのアクセスをティアード（破損）とみなしてリトライします。書き込みを行えるのは1つのライターのみです。2,097,140バイトを超えるペイロードおよびゼロ長のペイロードは拒否されます。

### ライブネス

チャンネルは、ジェネレーションが2000ミリ秒間更新されなかった時点でステール（陳腐化）とみなされ、以降`GetProfile()`/`GetCurrentFrame()`は`null`を返します。`IsReady`を`true`に保つには、一定のペースで公開してください。対となるMinatogawaブリッジは約50ミリ秒ごとにフラッシュします。

## オープンソース @ タヌ電

Rudolf.Adapters.SharedMemoryはApache 2.0ライセンスのオープンソースソフトウェア（OSS）です。ライセンスに従う限り、このリポジトリで提供されるコードを自由に配布・利用・改変できます。

ライセンスの全文はリポジトリのルートにあります。

## サポート

[タヌ電Discordサーバー](https://go.tanu.ch/tanuden-discord)

**© 2026 狸河電鉄**
