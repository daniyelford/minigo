# Minigo

<p align="center">
  <img src="../Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** — распределённая система объектного хранилища, написанная на Go. Она разделяет координацию хранения и хранение данных: Coordinator управляет узлами хранения и резервированиями, а Storage Node предоставляют ёмкость для размещения объектов.

> Minigo — независимый проект, а не сервер MinIO.

[English](../../README.md) · [فارسی](fa.md) · [Deutsch](de.md) · [Español](es.md) · [Français](fr.md) · [简体中文](zh.md) · [Русский](ru.md) · [日本語](ja.md)

## Обзор

В настоящее время Minigo состоит из трёх запускаемых сервисов:

- **Coordinator** — управляет регистрацией узлов хранения, их состоянием и ёмкостью, а также резервированием места.
- **Storage Node** — хранит данные объектов локально и сообщает Coordinator о своём состоянии и доступной ёмкости.
- **Web API** — предоставляет HTTP API для объектов и взаимодействует с Coordinator.

В репозитории есть PowerShell-скрипты для запуска и остановки сервисов, выполнения тестов, форматирования Go-кода, загрузки и скачивания объектов.

## Возможности

- Раздельные процессы Coordinator, Storage Node и Web API.
- Регистрация узлов хранения и отслеживание состояния с помощью heartbeat.
- Резервирование с учётом ёмкости: ключ объекта, требуемый размер в байтах и число реплик.
- Истечение срока действия и отмена резервирования.
- HTTP-загрузка и скачивание объектов через Web API.
- Хранение объектов на диске вместе с метаданными.
- Вспомогательные PowerShell-скрипты для локальной разработки и передачи файлов.

## Архитектура

```text
       Клиент / Приложение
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
           | Узлы        |
           | Heartbeats  |
           | Резервы     |
           | Индекс      |
           +-------------+
                |
          координация хранения
                |
                v
           +-------------+
           | Storage Node|
           |   :19001    |
           | Данные      |
           | Локальный диск
           +-------------+
```

Скрипт `scripts/run.ps1` запускает локальный Coordinator, один Storage Node (`node-1`) и Web API. Для дополнительных узлов необходимо задать уникальные ID, порты, адреса и каталоги данных.

## Требования

- Версия Go, указанная в [`go.mod`](../../go.mod) (проект разрабатывался с Go 1.26.4).
- Windows PowerShell для входящих в репозиторий `.ps1`-скриптов.
- Windows для предусмотренного сценария работы `run.ps1` и `stop.ps1`. Исходный код Go может поддерживать отдельные платформы, но скрипты используют команды и API Windows.

## Быстрый старт (Windows / PowerShell)

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
go mod download
```

### Запуск Minigo

Выполните из корня репозитория:

```powershell
.\scripts\run.ps1
```

Скрипт:

1. При необходимости создаёт настроенные каталоги данных Coordinator и Storage Node.
2. Перед запуском проверяет, отвечают ли сервисы уже сейчас.
3. При необходимости запускает Coordinator и ожидает доступности его health endpoint.
4. При необходимости запускает Storage Node и ожидает доступности его health endpoint.
5. Ожидает появления `node-1` в списке узлов Coordinator со статусом `online`.
6. При необходимости запускает Web API и проверяет его готовность.
7. Выводит адреса сервисов и сведения о ёмкости зарегистрированных узлов.

Сервисы запускаются в отдельных скрытых процессах PowerShell.

### Адреса сервисов

| Сервис | Адрес |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

ID узла по умолчанию — `node-1`. Данные Coordinator находятся в `data/coordinator`, данные узла — в `data/nodes/node-1`.

### Остановка Minigo

```powershell
.\scripts\stop.ps1
```

Скрипт остановки проверяет процессы, прослушивающие порты `19000`, `19001` и `18080`. Процесс останавливается только в том случае, если его командная строка соответствует шаблонам Minigo. Другие приложения, использующие эти порты, пропускаются.

> **Примечание:** скрипты запуска и остановки предназначены для Windows PowerShell и не рассчитаны на запуск без изменений в Linux или macOS.

## HTTP API

### Проверка состояния

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### Список узлов хранения

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

Ответ содержит ID, адрес, каталог данных, общую и свободную ёмкость, зарезервированную и занятую ёмкость, статус и временные метки heartbeat.

### Создание резервирования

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

Ответ содержит сведения о резервировании и выбранных узлах. Новое резервирование имеет статус `pending` и время истечения срока действия.

### Отмена резервирования

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

Повторно проверьте ёмкость узлов:

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

После обработки отмены зарезервированная ёмкость освобождается, а `reserved_bytes` обновляется.

## Загрузка и скачивание

Убедитесь, что файл `sample-upload.txt` находится в корне репозитория.

### Загрузка объекта

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### Скачивание объекта

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

Проверьте содержимое:

```powershell
Get-Content .\data\downloads\download-test.txt
```

### Прямое использование Web API

Маршрут загрузки объекта:

```text
PUT http://localhost:18080/objects/{object-key}
```

Пример с `curl.exe`:

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

Для получения объекта используется соответствующий маршрут:

```text
GET http://localhost:18080/objects/{object-key}
```

## Скрипты разработки

Запускайте из корня репозитория:

| Скрипт | Назначение |
|---|---|
| `.\scripts\run.ps1` | Запуск Coordinator, Storage Node и Web API |
| `.\scripts\stop.ps1` | Остановка процессов Minigo на сервисных портах |
| `.\scripts\test.ps1` | Запуск тестового сценария проекта |
| `.\scripts\format.ps1` | Форматирование исходников Go |
| `.\scripts\upload.ps1` | Загрузка локального файла |
| `.\scripts\download.ps1` | Скачивание объекта |

Также можно запустить набор тестов Go напрямую:

```powershell
go test ./...
```

## Структура проекта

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

## Планы развития

Планы будут обновляться по мере развития проекта. Возможные направления: расширение интеграционных тестов для нескольких узлов, мониторинг и диагностика, а также более подробная документация по развёртыванию.

## Участие в проекте

Сообщения об ошибках, предложения и pull request приветствуются. Перед крупными изменениями сначала создайте issue, чтобы обсудить предлагаемое решение.

## Лицензия

В этом репозитории пока не указана лицензия. До её добавления все права остаются за правообладателем.
