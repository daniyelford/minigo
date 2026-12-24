# Minigo

<p align="center">
  <img src="../Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** es un sistema distribuido de almacenamiento de objetos escrito en Go. Separa la coordinación del almacenamiento de datos: un Coordinator administra los nodos de almacenamiento y las reservas, mientras que los Storage Nodes proporcionan la capacidad para guardar objetos.

> Minigo es un proyecto independiente; no es el servidor MinIO.

[English](../../README.md) · [فارسی](fa.md) · [Deutsch](de.md) · [Español](es.md) · [Français](fr.md) · [简体中文](zh.md) · [Русский](ru.md) · [日本語](ja.md)

## Descripción general

Actualmente Minigo consta de tres servicios ejecutables:

- **Coordinator** — administra el registro de los nodos, su estado y capacidad, y las reservas de almacenamiento.
- **Storage Node** — almacena los datos de los objetos localmente e informa al Coordinator de su estado y capacidad.
- **Web API** — expone la API HTTP de objetos y se comunica con el Coordinator.

El repositorio incluye scripts de PowerShell para iniciar y detener los servicios, ejecutar pruebas, formatear el código Go y subir o descargar objetos.

## Características

- Procesos independientes para Coordinator, Storage Node y Web API.
- Registro de nodos y seguimiento del estado mediante heartbeats.
- Reservas basadas en la capacidad, con clave del objeto, bytes requeridos y número de réplicas.
- Expiración y cancelación de reservas.
- Carga y descarga HTTP mediante Web API.
- Almacenamiento de objetos en disco con metadatos.
- Scripts PowerShell para desarrollo local y transferencia de archivos.

## Arquitectura

```text
       Cliente / Aplicación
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
           | Nodos       |
           | Heartbeats  |
           | Reservas    |
           | Índice      |
           +-------------+
                |
        coordinación de almacenamiento
                |
                v
           +-------------+
           | Storage Node|
           |   :19001    |
           | Datos       |
           | Disco local |
           +-------------+
```

El script `scripts/run.ps1` inicia un Coordinator local, un Storage Node (`node-1`) y Web API. Para añadir nodos se deben configurar IDs, puertos, direcciones y directorios de datos únicos.

## Requisitos

- La versión de Go indicada en [`go.mod`](../../go.mod) (el proyecto se ha desarrollado con Go 1.26.4).
- Windows PowerShell para los scripts `.ps1`.
- Windows para el flujo de trabajo proporcionado por `run.ps1` y `stop.ps1`. El código Go puede incluir compatibilidad específica de plataforma, pero estos scripts utilizan comandos y API de Windows.

## Inicio rápido (Windows / PowerShell)

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
go mod download
```

### Iniciar Minigo

Ejecuta desde la raíz del repositorio:

```powershell
.\scripts\run.ps1
```

El script:

1. Crea los directorios de datos configurados si no existen.
2. Comprueba si los servicios ya responden antes de iniciarlos.
3. Inicia el Coordinator si hace falta y espera su endpoint de salud.
4. Inicia el Storage Node si hace falta y espera su endpoint de salud.
5. Espera a que `node-1` aparezca como `online` en la lista de nodos del Coordinator.
6. Inicia Web API si hace falta y comprueba que esté disponible.
7. Muestra las direcciones de los servicios y la capacidad de los nodos registrados.

Los servicios se ejecutan en procesos independientes de PowerShell ocultos.

### Direcciones de los servicios

| Servicio | Dirección |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

El ID predeterminado del nodo es `node-1`. Los datos del Coordinator se guardan en `data/coordinator` y los del nodo en `data/nodes/node-1`.

### Detener Minigo

```powershell
.\scripts\stop.ps1
```

El script de parada comprueba los procesos que escuchan en los puertos `19000`, `19001` y `18080`. Solo detiene un proceso si su línea de comandos coincide con patrones relacionados con Minigo; omite las aplicaciones ajenas que utilicen esos puertos.

> **Nota:** Los scripts de inicio y parada son para Windows PowerShell y no están diseñados para ejecutarse sin cambios en Linux o macOS.

## API HTTP

### Comprobaciones de salud

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### Listar nodos

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

La respuesta incluye ID, dirección, directorio de datos, capacidad total y libre, capacidad reservada y comprometida, estado y marcas de tiempo del heartbeat.

### Crear una reserva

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

La respuesta incluye la reserva y los nodos seleccionados. Una reserva recién creada tiene el estado `pending` y una hora de expiración.

### Cancelar una reserva

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

Comprueba de nuevo la capacidad:

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

Una vez procesada la cancelación, se libera la capacidad reservada y se actualiza `reserved_bytes`.

## Subida y descarga

Asegúrate de que `sample-upload.txt` exista en la raíz del repositorio.

### Subir un objeto

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### Descargar un objeto

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

Verifica el contenido:

```powershell
Get-Content .\data\downloads\download-test.txt
```

### Usar Web API directamente

La ruta de subida es:

```text
PUT http://localhost:18080/objects/{object-key}
```

Ejemplo con `curl.exe`:

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

Para recuperar un objeto se utiliza la ruta correspondiente:

```text
GET http://localhost:18080/objects/{object-key}
```

## Scripts de desarrollo

Ejecuta desde la raíz del repositorio:

| Script | Propósito |
|---|---|
| `.\scripts\run.ps1` | Iniciar Coordinator, Storage Node y Web API |
| `.\scripts\stop.ps1` | Detener procesos Minigo en los puertos de servicio |
| `.\scripts\test.ps1` | Ejecutar el flujo de pruebas del proyecto |
| `.\scripts\format.ps1` | Formatear los archivos Go |
| `.\scripts\upload.ps1` | Subir un archivo local |
| `.\scripts\download.ps1` | Descargar un objeto |

También puedes ejecutar directamente las pruebas de Go:

```powershell
go test ./...
```

## Estructura del proyecto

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

## Hoja de ruta

La hoja de ruta evolucionará junto con el proyecto. Algunas áreas posibles son ampliar las pruebas de integración multinodo, la observabilidad operativa y la documentación de despliegue.

## Contribuciones

Se agradecen los informes de errores, las sugerencias y los pull requests. Para cambios importantes, abre primero un issue para debatir la propuesta.

## Licencia

Actualmente este repositorio no especifica una licencia. Hasta que se añada una, todos los derechos quedan reservados por el titular de los derechos de autor.
