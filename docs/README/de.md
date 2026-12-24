# Minigo

<p align="center">
  <img src="../Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** ist ein verteiltes Object-Storage-System, das in Go entwickelt wird. Koordination und Datenspeicherung sind getrennt: Der Coordinator verwaltet Storage Nodes und Reservierungen; die Storage Nodes stellen Speicherplatz für Objekte bereit.

> Minigo ist ein eigenständiges Projekt und nicht der MinIO-Server.

[English](../../README.md) · [فارسی](fa.md) · [Deutsch](de.md) · [Español](es.md) · [Français](fr.md) · [简体中文](zh.md) · [Русский](ru.md) · [日本語](ja.md)

## Überblick

Minigo besteht derzeit aus drei ausführbaren Diensten:

- **Coordinator** — verwaltet die Registrierung der Storage Nodes, deren Status und Kapazität sowie Speicherreservierungen.
- **Storage Node** — speichert Objektdaten lokal und meldet Zustand und Kapazität an den Coordinator.
- **Web API** — stellt die HTTP-Objekt-API bereit und kommuniziert mit dem Coordinator.

Das Repository enthält PowerShell-Skripte zum Starten und Beenden der Dienste, zum Ausführen von Tests, Formatieren des Go-Codes sowie zum Hoch- und Herunterladen von Objekten.

## Funktionen

- Getrennte Prozesse für Coordinator, Storage Node und Web API
- Registrierung von Storage Nodes und Statusüberwachung per Heartbeat
- Kapazitätsbasierte Reservierungen mit Objektschlüssel, benötigter Bytezahl und Replikatanzahl
- Ablauf und Stornierung von Reservierungen
- HTTP-Upload und -Download über die Web API
- Datenträgerbasierte Objektspeicherung mit Metadaten
- PowerShell-Hilfsskripte für lokale Entwicklung und Dateiübertragung

## Architektur

```text
        Client / Anwendung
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
           | Nodes       |
           | Heartbeats  |
           | Reservierungen
           | Objektindex |
           +-------------+
                |
        Speicherkoordination
                |
                v
           +-------------+
           | Storage Node|
           |   :19001    |
           | Objektdaten |
           | Lokaler Datenträger
           +-------------+
```

Das Skript `scripts/run.ps1` startet einen lokalen Coordinator, einen Storage Node (`node-1`) und die Web API. Für weitere Nodes müssen eindeutige IDs, Ports, Adressen und Datenverzeichnisse verwendet werden.

## Voraussetzungen

- Die in [`go.mod`](../../go.mod) angegebene Go-Version (die Entwicklung erfolgte mit Go 1.26.4).
- Windows PowerShell für die enthaltenen `.ps1`-Skripte.
- Windows für den vorgesehenen Workflow mit `run.ps1` und `stop.ps1`. Der Go-Code kann plattformspezifische Unterstützung enthalten; die Skripte verwenden jedoch Windows-Befehle und -APIs.

## Schnellstart (Windows / PowerShell)

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
go mod download
```

### Minigo starten

Im Stammverzeichnis des Repositorys ausführen:

```powershell
.\scripts\run.ps1
```

Das Skript:

1. Erstellt bei Bedarf die konfigurierten Datenverzeichnisse.
2. Prüft vor dem Start, ob die Dienste bereits erreichbar sind.
3. Startet bei Bedarf den Coordinator und wartet auf dessen Health-Endpunkt.
4. Startet bei Bedarf den Storage Node und wartet auf dessen Health-Endpunkt.
5. Wartet, bis `node-1` beim Coordinator mit Status `online` registriert ist.
6. Startet bei Bedarf die Web API und prüft deren Bereitschaft.
7. Gibt Dienstadressen und Kapazitätsinformationen registrierter Nodes aus.

Die Dienste laufen in separaten, ausgeblendeten PowerShell-Prozessen.

### Dienstadressen

| Dienst | Adresse |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

Die Standard-Node-ID lautet `node-1`. Coordinator-Daten liegen unter `data/coordinator`, Node-Daten unter `data/nodes/node-1`.

### Minigo beenden

```powershell
.\scripts\stop.ps1
```

Das Stoppskript prüft lauschende Prozesse auf den Ports `19000`, `19001` und `18080`. Ein Prozess wird nur beendet, wenn seine Befehlszeile zu Minigo-Mustern passt. Andere Anwendungen auf diesen Ports werden übersprungen.

> **Hinweis:** Die Start- und Stoppskripte sind für Windows PowerShell vorgesehen und funktionieren nicht unverändert unter Linux oder macOS.

## HTTP-API

### Health Checks

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### Storage Nodes auflisten

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

Die Antwort enthält unter anderem ID, Adresse, Datenverzeichnis, Gesamtkapazität, freien, reservierten und belegten Speicher, Status und Heartbeat-Zeitstempel.

### Reservierung erstellen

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

Die Antwort enthält Reservierungs- und ausgewählte Node-Informationen. Eine neue Reservierung hat den Status `pending` und einen Ablaufzeitpunkt.

### Reservierung stornieren

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

Kapazität erneut prüfen:

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

Nach der Verarbeitung der Stornierung wird die reservierte Kapazität freigegeben und `reserved_bytes` aktualisiert.

## Upload und Download

Stellen Sie sicher, dass `sample-upload.txt` im Repository-Stammverzeichnis vorhanden ist.

### Upload

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### Download

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

Inhalt prüfen:

```powershell
Get-Content .\data\downloads\download-test.txt
```

### Web API direkt verwenden

Upload-Endpunkt:

```text
PUT http://localhost:18080/objects/{object-key}
```

Beispiel mit `curl.exe`:

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

Zum Abrufen eines Objekts dient:

```text
GET http://localhost:18080/objects/{object-key}
```

## Entwicklungsskripte

Aus dem Repository-Stammverzeichnis ausführen:

| Skript | Zweck |
|---|---|
| `.\scripts\run.ps1` | Coordinator, Storage Node und Web API starten |
| `.\scripts\stop.ps1` | Minigo-Prozesse auf den Dienstports beenden |
| `.\scripts\test.ps1` | Testablauf des Projekts ausführen |
| `.\scripts\format.ps1` | Go-Quelldateien formatieren |
| `.\scripts\upload.ps1` | Lokale Datei hochladen |
| `.\scripts\download.ps1` | Objekt herunterladen |

Alternativ kann die Go-Testsuite direkt gestartet werden:

```powershell
go test ./...
```

## Projektstruktur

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

## Roadmap

Die Roadmap entwickelt sich mit dem Projekt weiter. Mögliche nächste Bereiche sind umfassendere Multi-Node-Integrationstests, betriebliche Beobachtbarkeit und ausführlichere Deployment-Dokumentation.

## Mitwirken

Fehlerberichte, Vorschläge und Pull Requests sind willkommen. Größere Änderungen sollten zunächst in einem Issue besprochen werden.

## Lizenz

In diesem Repository ist derzeit keine Lizenz angegeben. Bis eine Lizenz hinzugefügt wird, bleiben alle Rechte beim Rechteinhaber.
