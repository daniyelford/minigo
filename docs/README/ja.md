# Minigo

<p align="center">
  <img src="../Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** は Go で開発された分散オブジェクトストレージシステムです。ストレージの調整とオブジェクトデータの保存を分離しています。Coordinator がストレージノードと予約を管理し、Storage Node がオブジェクトを保存するための容量を提供します。

> Minigo は独立したプロジェクトであり、MinIO Server ではありません。

[English](../../README.md) · [فارسی](fa.md) · [Deutsch](de.md) · [Español](es.md) · [Français](fr.md) · [简体中文](zh.md) · [Русский](ru.md) · [日本語](ja.md)

## 概要

Minigo は現在、次の 3 つの実行可能なサービスで構成されています。

- **Coordinator** — ストレージノードの登録、状態、容量、およびストレージ予約を管理します。
- **Storage Node** — オブジェクトデータをローカルに保存し、稼働状態と容量を Coordinator に報告します。
- **Web API** — オブジェクト用 HTTP API を公開し、Coordinator と通信します。

リポジトリには、サービスの起動・停止、テスト実行、Go コードの整形、オブジェクトのアップロード・ダウンロードを行う PowerShell スクリプトが含まれています。

## 主な機能

- Coordinator、Storage Node、Web API を個別のプロセスとして実行
- ストレージノードの登録と heartbeat による状態管理
- オブジェクトキー、必要バイト数、レプリカ数を指定した容量ベースの予約
- 予約の有効期限とキャンセル
- Web API 経由の HTTP オブジェクトアップロード／ダウンロード
- メタデータを伴うディスクベースのオブジェクト保存
- ローカル開発とファイル転送用の PowerShell スクリプト

## アーキテクチャ

```text
        クライアント / アプリケーション
                  |
                  v
             +----------+
             | Web API  |
             |  :18080  |
             +----------+
                  |
                  v
             +-------------+
             | Coordinator |
             |   :19000    |
             | ノード管理  |
             | Heartbeat   |
             | 予約管理    |
             | オブジェクト索引
             +-------------+
                  |
              ストレージ調整
                  |
                  v
             +-------------+
             | Storage Node|
             |   :19001    |
             | オブジェクトデータ
             | ローカルディスク
             +-------------+
```

`scripts/run.ps1` は、ローカルの Coordinator 1 つ、Storage Node（`node-1`）1 つ、および Web API を起動します。ノードを追加する場合は、それぞれに一意の ID、ポート、アドレス、データディレクトリを設定してください。

## 必要条件

- [`go.mod`](../../go.mod) に記載された Go バージョン（本プロジェクトは Go 1.26.4 で開発されています）。
- `.ps1` スクリプトの実行に Windows PowerShell が必要です。
- 提供されている `run.ps1` と `stop.ps1` のワークフローには Windows が必要です。Go のソースコードには OS ごとの対応が含まれる場合がありますが、これらのスクリプトは Windows のコマンドと API を使用します。

## クイックスタート（Windows / PowerShell）

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
go mod download
```

### Minigo の起動

リポジトリのルートディレクトリで実行します。

```powershell
.\scripts\run.ps1
```

このスクリプトは次の処理を行います。

1. 必要に応じて Coordinator と Storage Node のデータディレクトリを作成します。
2. 起動前に各サービスがすでに応答しているか確認します。
3. 必要な場合は Coordinator を起動し、health エンドポイントが利用可能になるまで待ちます。
4. 必要な場合は Storage Node を起動し、health エンドポイントが利用可能になるまで待ちます。
5. `node-1` が Coordinator のノード一覧に `online` として登録されるまで待ちます。
6. 必要な場合は Web API を起動し、準備完了を確認します。
7. サービスのアドレスと登録済みノードの容量情報を表示します。

各サービスは、個別の非表示 PowerShell プロセスで実行されます。

### サービスアドレス

| サービス | アドレス |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

デフォルトのノード ID は `node-1` です。Coordinator のデータは `data/coordinator`、ノードのデータは `data/nodes/node-1` に保存されます。

### Minigo の停止

```powershell
.\scripts\stop.ps1
```

停止スクリプトは、ポート `19000`、`19001`、`18080` で待ち受けているプロセスを確認します。コマンドラインが Minigo 関連のパターンに一致するプロセスだけを停止し、これらのポートを使用している無関係なアプリケーションはスキップします。

> **注意：** 起動・停止スクリプトは Windows PowerShell 用です。Linux や macOS で変更せずに実行することは想定していません。

## HTTP API

### ヘルスチェック

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### ストレージノード一覧

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

レスポンスには、ID、アドレス、データディレクトリ、総容量、空き容量、予約済み容量、コミット済み容量、状態、heartbeat の時刻などが含まれます。

### ストレージ予約の作成

```powershell
$body = @{
    object_key     = "integration-test/reservation.bin"
    required_bytes = 1048576
    replicas       = 1
} | ConvertTo-Json

$reservation = Invoke-RestMethod `
    -Uri http://localhost:19000/reservations `
    -Method Post `
    -ContentType "application/json" `
    -Body $body

$reservation | ConvertTo-Json -Depth 10
```

レスポンスには予約情報と選択されたノード情報が含まれます。新規予約の状態は `pending` で、有効期限も含まれます。

### 予約のキャンセル

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

ノード容量を再確認します。

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

キャンセル処理後、予約容量が解放され、`reserved_bytes` が更新されます。

## アップロードとダウンロード

リポジトリのルートに `sample-upload.txt` が存在することを確認してください。

### オブジェクトのアップロード

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### オブジェクトのダウンロード

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

ダウンロードした内容を確認します。

```powershell
Get-Content .\data\downloads\download-test.txt
```

### Web API を直接使用する

オブジェクトのアップロード先：

```text
PUT http://localhost:18080/objects/{object-key}
```

`curl.exe` の例：

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

オブジェクトの取得には対応するルートを使用します。

```text
GET http://localhost:18080/objects/{object-key}
```

## 開発用スクリプト

リポジトリのルートから実行してください。

| スクリプト | 用途 |
|---|---|
| `.\scripts\run.ps1` | Coordinator、Storage Node、Web API を起動 |
| `.\scripts\stop.ps1` | サービスポート上の Minigo プロセスを停止 |
| `.\scripts\test.ps1` | プロジェクトのテストワークフローを実行 |
| `.\scripts\format.ps1` | Go ソースファイルを整形 |
| `.\scripts\upload.ps1` | ローカルファイルをアップロード |
| `.\scripts\download.ps1` | オブジェクトをダウンロード |

Go のテストスイートを直接実行することもできます。

```powershell
go test ./...
```

## プロジェクト構成

```text
minigo/
├── cmd/
│   ├── coordinator/
│   ├── storage-node/
│   └── web-api/
├── internal/
│   ├── clients/
│   ├── coordinator/
│   ├── disk/
│   ├── node/
│   ├── services/
│   └── web/
├── pkg/
│   └── storage/
├── scripts/
│   ├── download.ps1
│   ├── format.ps1
│   ├── run.ps1
│   ├── stop.ps1
│   ├── test.ps1
│   └── upload.ps1
├── tests/
├── go.mod
└── README.md
```

<p align="center">
  <img src="../minigo.webp" alt="Minigo - Distributed Object Storage" width="600">
</p>

## ロードマップ

ロードマップはプロジェクトの進展に合わせて更新されます。複数ノードの統合テスト、運用監視、デプロイ手順のドキュメント拡充などが今後の検討領域です。

## コントリビューション

不具合報告、提案、Pull Request を歓迎します。大きな変更を行う場合は、まず Issue を作成して提案内容を相談してください。

## ライセンス

現在、このリポジトリにはライセンスが指定されていません。ライセンスが追加されるまでは、すべての権利は著作権者に留保されます。
