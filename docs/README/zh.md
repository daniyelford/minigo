# Minigo

<p align="center">
  <img src="../Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** 是一个使用 Go 编写的分布式对象存储系统。它将存储协调与对象数据存储分离：Coordinator 负责管理存储节点和存储预留，Storage Node 提供实际的对象存储容量。

> Minigo 是一个独立项目，并不是 MinIO Server。

[English](../../README.md) · [فارسی](fa.md) · [Deutsch](de.md) · [Español](es.md) · [Français](fr.md) · [简体中文](zh.md) · [Русский](ru.md) · [日本語](ja.md)

## 项目简介

Minigo 目前包含三个可运行的服务：

- **Coordinator** — 管理存储节点注册、节点状态与容量信息，以及存储预留。
- **Storage Node** — 在本地保存对象数据，并向 Coordinator 报告健康状态和容量。
- **Web API** — 提供对象 HTTP API，并与 Coordinator 通信。

仓库提供 PowerShell 脚本，用于启动和停止服务、运行测试、格式化 Go 代码，以及上传和下载对象。

## 功能特性

- Coordinator、Storage Node 和 Web API 分离运行。
- 存储节点注册及基于 heartbeat 的状态跟踪。
- 根据对象键、所需字节数和副本数量进行容量预留。
- 预留过期与取消。
- 通过 Web API 使用 HTTP 上传和下载对象。
- 基于磁盘的对象存储及元数据。
- 用于本地开发和文件传输的 PowerShell 辅助脚本。

## 架构

```text
          客户端 / 应用程序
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
             | 节点管理    |
             | Heartbeat   |
             | 存储预留    |
             | 对象索引    |
             +-------------+
                  |
              存储协调
                  |
                  v
             +-------------+
             | Storage Node|
             |   :19001    |
             | 对象数据    |
             | 本地磁盘    |
             +-------------+
```

`scripts/run.ps1` 会在本机启动一个 Coordinator、一个 Storage Node（`node-1`）和 Web API。若要增加节点，需要为每个节点配置唯一的 ID、端口、地址和数据目录。

## 环境要求

- [`go.mod`](../../go.mod) 中指定的 Go 版本（项目使用 Go 1.26.4 开发）。
- 运行 `.ps1` 脚本需要 Windows PowerShell。
- 当前提供的 `run.ps1` 和 `stop.ps1` 工作流面向 Windows。Go 源码可能包含平台相关支持，但这些脚本使用 Windows 命令和 API。

## 快速开始（Windows / PowerShell）

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
go mod download
```

### 启动 Minigo

在仓库根目录执行：

```powershell
.\scripts\run.ps1
```

该脚本会：

1. 在需要时创建 Coordinator 和 Storage Node 的数据目录。
2. 启动前检查各服务是否已经正常响应。
3. 如有需要，启动 Coordinator 并等待其健康检查端点就绪。
4. 如有需要，启动 Storage Node 并等待其健康检查端点就绪。
5. 等待 `node-1` 以 `online` 状态注册到 Coordinator 的节点列表。
6. 如有需要，启动 Web API 并等待其就绪。
7. 显示服务地址及已注册节点的容量信息。

服务会在独立的隐藏 PowerShell 进程中运行。

### 服务地址

| 服务 | 地址 |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

默认节点 ID 为 `node-1`。Coordinator 数据保存在 `data/coordinator`，节点数据保存在 `data/nodes/node-1`。

### 停止 Minigo

```powershell
.\scripts\stop.ps1
```

停止脚本会检查端口 `19000`、`19001` 和 `18080` 上处于监听状态的进程。只有命令行匹配 Minigo 相关模式的进程才会被停止；使用这些端口的其他应用会被跳过。

> **注意：** 启动和停止脚本适用于 Windows PowerShell，不能保证在 Linux 或 macOS 上不经修改直接运行。

## HTTP API

### 健康检查

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### 列出存储节点

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

响应包含节点 ID、地址、数据目录、总容量、可用容量、预留容量、已提交容量、状态和 heartbeat 时间戳等信息。

### 创建存储预留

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

响应包含预留详情和选中的节点信息。新创建的预留状态为 `pending`，并包含过期时间。

### 取消预留

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

再次检查节点容量：

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

取消操作处理完成后，预留容量会被释放，节点的 `reserved_bytes` 会更新。

## 上传与下载

请确保仓库根目录中存在 `sample-upload.txt`。

### 上传对象

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### 下载对象

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

检查下载内容：

```powershell
Get-Content .\data\downloads\download-test.txt
```

### 直接使用 Web API

对象上传路由：

```text
PUT http://localhost:18080/objects/{object-key}
```

使用 `curl.exe` 的示例：

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

获取对象使用对应路由：

```text
GET http://localhost:18080/objects/{object-key}
```

## 开发脚本

请在仓库根目录运行：

| 脚本 | 用途 |
|---|---|
| `.\scripts\run.ps1` | 启动 Coordinator、Storage Node 和 Web API |
| `.\scripts\stop.ps1` | 停止服务端口上的 Minigo 进程 |
| `.\scripts\test.ps1` | 运行项目测试流程 |
| `.\scripts\format.ps1` | 格式化 Go 源文件 |
| `.\scripts\upload.ps1` | 上传本地文件 |
| `.\scripts\download.ps1` | 下载对象 |

也可以直接运行 Go 测试套件：

```powershell
go test ./...
```

## 项目结构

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

## 路线图

路线图将随着项目发展持续更新。后续可考虑扩展多节点集成测试、运行监控能力和部署文档。

## 参与贡献

欢迎提交问题、建议和 Pull Request。对于较大的改动，请先创建 Issue 讨论方案。

## 许可证

当前仓库尚未指定许可证。在添加许可证之前，所有权利均由版权所有者保留。
