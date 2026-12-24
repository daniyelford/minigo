# Minigo

**Minigo** is a distributed object storage system written in Go. It separates storage coordination from object data storage: a Coordinator manages storage nodes and reservations, while Storage Nodes provide the storage capacity used by the system.

> Minigo is an independent project. It is not the MinIO server.

## Overview

Minigo currently includes two main services:

- **Coordinator** — tracks registered storage nodes, their availability and capacity, and handles storage reservations.
- **Storage Node** — runs as an individual storage process, reports its status and available capacity to the Coordinator, and provides the storage backend used by Minigo.

The repository also includes PowerShell scripts for uploading and downloading objects.

## Features

- Coordinator and Storage Node processes are separate.
- Storage nodes register with the Coordinator and report heartbeat and capacity information.
- Storage reservations specify an object key, required capacity, and replica count.
- Reservation records include an ID, selected node IDs, status, creation time, and expiration time.
- Reservation cancellation releases the reserved capacity.
- PowerShell scripts are provided for object upload and download.
- Storage nodes use configurable IDs, listen addresses, advertised addresses, and data directories.

## Architecture

```text
                    Client / PowerShell scripts
                              |
                              v
                     +------------------+
                     |    Coordinator   |
                     |                  |
                     | Node management  |
                     | Heartbeats       |
                     | Reservations     |
                     +------------------+
                              |
                 node registration / heartbeat
                 reservation coordination
                              |
                              v
                     +------------------+
                     |   Storage Node   |
                     |                  |
                     | Object data      |
                     | Capacity report  |
                     +------------------+
                              |
                              v
                        Local data directory
```

A deployment can run multiple Storage Node processes, each with its own node ID and data directory. The actual replica placement and behavior depend on the available nodes and the requested reservation.

## Requirements

- Go **1.26.4** (the version declared in `go.mod`)
- PowerShell for the included `.ps1` helper scripts

## Getting Started

Clone the repository and enter the project directory:

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
```

Download Go module dependencies:

```powershell
go mod download
```

### 1. Start the Coordinator

Open a terminal in the project directory:

```powershell
go run ./cmd/coordinator
```

The examples below use the Coordinator address:

```text
http://localhost:19000
```

### 2. Start a Storage Node

Open a second terminal in the project directory:

```powershell
go run ./cmd/storage-node `
    -id node-1 `
    -listen :19001 `
    -address http://localhost:19001 `
    -data .\data-node-1 `
    -coordinator http://localhost:19000
```

The node uses `node-1` as its ID and stores its data in `.\data-node-1`.

> Keep the Coordinator and Storage Node terminals running while executing the API and upload/download examples.

## API Examples

The following examples use PowerShell and the default addresses shown above.

### List Storage Nodes

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

The response contains the registered nodes and information such as:

- Node ID and address
- Data directory
- Total and free capacity
- Reserved and committed capacity
- Node status
- Last heartbeat time

### Create a Storage Reservation

Create a reservation for a 1 MiB object with one replica:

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

The response includes the reservation details and the selected storage node information. A newly created reservation has the `pending` status and an expiration time.

### Cancel a Reservation

Get the reservation ID and send a DELETE request:

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

Check the node capacity again:

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

The `reserved_bytes` value should reflect the released reservation after the node's capacity information is updated.

## Upload and Download

The repository includes PowerShell scripts for these operations.

### Upload an Object

Make sure `sample-upload.txt` exists in the project directory, then run:

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### Download an Object

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\downloads\download-test.txt"
```

### Verify the Download

```powershell
Get-Content .\downloads\download-test.txt
```

The downloaded content should match the source file.

## Configuration

The Storage Node example uses these command-line options:

| Option | Example | Description |
|---|---|---|
| `-id` | `node-1` | Unique identifier for the storage node |
| `-listen` | `:19001` | Network address on which the node listens |
| `-address` | `http://localhost:19001` | Address advertised to the Coordinator |
| `-data` | `.\data-node-1` | Local directory used for node data |
| `-coordinator` | `http://localhost:19000` | Coordinator base URL |

Adjust the addresses and data directory for your environment. When running multiple nodes on the same machine, use a different node ID, listening port, advertised address, and data directory for each node.

## Project Structure

```text
minigo/
├── cmd/
│   ├── coordinator/
│   └── storage-node/
├── internal/
├── pkg/
│   └── storage/
├── scripts/
│   ├── upload.ps1
│   └── download.ps1
├── go.mod
└── README.md
```

## Development

Run the Go test suite from the repository root:

```powershell
go test ./...
```

## Roadmap

The roadmap will evolve as the project develops. Potential areas of future work include:

- More complete API and configuration documentation
- Expanded integration tests
- Multi-node deployment and replication testing
- Operational monitoring and diagnostics

## Contributing

Issues, suggestions, and pull requests are welcome. For significant changes, please open an issue first to discuss the proposed implementation.

## License

No license is currently specified in this repository. Until a license is added, all rights are reserved by the copyright holder.
