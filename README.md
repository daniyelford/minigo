# Minigo

<p align="center">
  <img src="./docs/Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** is a distributed object storage system written in Go. It separates storage coordination from object data storage: a Coordinator manages storage nodes and reservations, while Storage Nodes provide the capacity used to store objects.

> Minigo is an independent project. It is not the MinIO server.

[English](../../README.md) · [فارسی](docs/README/fa.md) · [Deutsch](docs/README/de.md) · [Español](docs/README/es.md) · [Français](docs/README/fr.md) · [简体中文](docs/README/zh.md) · [Русский](docs/README/ru.md) · [日本語](docs/README/ja.md)

## Overview

Minigo currently consists of three runnable services:

- **Coordinator** — manages storage-node registration, node status and capacity information, and storage reservations.
- **Storage Node** — stores object data locally and reports its health and capacity to the Coordinator.
- **Web API** — exposes the HTTP object API and communicates with the Coordinator.

The repository includes PowerShell scripts to start and stop the local services, run tests, format Go code, and upload or download objects.

## Features

- Separate Coordinator, Storage Node, and Web API processes.
- Storage-node registration and heartbeat-based status tracking.
- Capacity-aware storage reservations with requested object key, byte size, and replica count.
- Reservation expiration and cancellation.
- HTTP object upload and download through the Web API.
- Disk-backed object storage with metadata.
- PowerShell helper scripts for local development and object transfer.

## Architecture

```text
              Client / Application
                      |
                      | HTTP
                      v
              +----------------+
              |    Web API     |
              |    :18080      |
              +----------------+
                      |
                      v
              +----------------+
              |  Coordinator   |
              |    :19000      |
              |                |
              | Node registry  |
              | Heartbeats     |
              | Reservations   |
              | Object index   |
              +----------------+
                      |
             node selection and
             storage coordination
                      |
                      v
              +----------------+
              |  Storage Node  |
              |    :19001      |
              |                |
              | Object data    |
              | Local disk     |
              +----------------+
```

The included `scripts/run.ps1` starts one local Coordinator, one Storage Node (`node-1`), and the Web API. The architecture supports running storage-node processes separately; configure unique IDs, ports, addresses, and data directories for additional nodes.

## Requirements

- Go version specified by [`go.mod`](go.mod) (the project has been developed with Go 1.26.4).
- Windows PowerShell for the included `.ps1` scripts.
- A Windows environment for the supplied `run.ps1` and `stop.ps1` workflow. The Go source may have platform-specific support, but these scripts use Windows commands and APIs.

## Quick Start (Windows / PowerShell)

Clone the repository:

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
```

Download dependencies:

```powershell
go mod download
```

### Start Minigo

Run the startup script from the repository root:

```powershell
.\scripts\run.ps1
```

The script:

1. Creates the configured Coordinator and Storage Node data directories if they do not exist.
2. Checks whether each service is already responding before starting it.
3. Starts the Coordinator if needed and waits for its health endpoint.
4. Starts the Storage Node if needed and waits for its health endpoint.
5. Waits for `node-1` to appear as `online` in the Coordinator's node list.
6. Starts the Web API if needed and waits for its health endpoint.
7. Prints service addresses and registered-node capacity information.

Services are started in separate hidden PowerShell processes. Keep the machine running while using Minigo.

### Service addresses

| Service | Address |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

The default local node ID is `node-1`. The startup script stores Coordinator state under `data/coordinator` and node data under `data/nodes/node-1`.

### Stop Minigo

Run:

```powershell
.\scripts\stop.ps1
```

The stop script checks listening processes on ports `19000`, `19001`, and `18080`. It stops a process only when its command line matches Minigo-related process patterns; unrelated applications using those ports are skipped.

> **Note:** The supplied start/stop scripts are Windows PowerShell scripts. They are not Bash scripts and are not intended to run unchanged on Linux or macOS.

## HTTP API

The following endpoints are available in the default local setup.

### Health checks

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### List storage nodes

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

The response includes registered-node information such as ID, address, data directory, total/free capacity, reserved/committed capacity, status, and heartbeat timestamps.

### Create a reservation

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

The response contains the reservation and selected node information. A newly created reservation is reported with `pending` status and includes an expiration time.

### Cancel a reservation

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

Check node capacity again:

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

After cancellation is processed, the reservation's capacity is released and the node's `reserved_bytes` is updated.

## Upload and Download

### Upload with the helper script

Ensure that `sample-upload.txt` exists in the repository root:

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### Download with the helper script

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

Verify the downloaded content:

```powershell
Get-Content .\data\downloads\download-test.txt
```

### Use the Web API directly

The Web API object upload route is:

```text
PUT http://localhost:18080/objects/{object-key}
```

For example, using `curl.exe`:

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

The Web API also provides object retrieval using the corresponding object route:

```text
GET http://localhost:18080/objects/{object-key}
```

## Development Scripts

Run these scripts from the repository root:

| Script | Purpose |
|---|---|
| `.\scripts\run.ps1` | Start Coordinator, Storage Node, and Web API |
| `.\scripts\stop.ps1` | Stop Minigo processes on the configured service ports |
| `.\scripts\test.ps1` | Run the project's test workflow |
| `.\scripts\format.ps1` | Format Go source files |
| `.\scripts\upload.ps1` | Upload a local file |
| `.\scripts\download.ps1` | Download an object |

You can also run the Go test suite directly:

```powershell
go test ./...
```

## Project Structure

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
  <img src="./docs/minigo.webp" alt="Minigo - Distributed Object Storage" width="600">
</p>

## Roadmap

The roadmap will evolve with the project. Areas for continued development may include broader multi-node integration coverage, operational observability, and expanded deployment documentation.

## Contributing

Issues, suggestions, and pull requests are welcome. For significant changes, please open an issue first to discuss the proposed implementation.

## License

No license is currently specified in this repository. Until a license is added, all rights are reserved by the copyright holder.
