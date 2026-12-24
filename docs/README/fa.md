# Minigo

<p align="center">
  <img src="../Minigo-Distributed-Storage-Logo.png" alt="Minigo - Distributed Object Storage" width="600">
</p>

**Minigo** یک سامانهٔ ذخیره‌سازی اشیای توزیع‌شده است که با Go نوشته شده است. این پروژه هماهنگی ذخیره‌سازی را از نگهداری داده‌ها جدا می‌کند: Coordinator گره‌های ذخیره‌سازی و رزروها را مدیریت می‌کند و Storage Nodeها فضای لازم برای ذخیرهٔ اشیا را فراهم می‌کنند.

> Minigo پروژه‌ای مستقل است و سرور MinIO نیست.

[English](../../README.md) · [فارسی](fa.md) · [Deutsch](de.md) · [Español](es.md) · [Français](fr.md) · [简体中文](zh.md) · [Русский](ru.md) · [日本語](ja.md)

## معرفی

Minigo در حال حاضر از سه سرویس اجرایی تشکیل شده است:

- **Coordinator** — ثبت گره‌ها، وضعیت و ظرفیت آن‌ها و رزرو فضای ذخیره‌سازی را مدیریت می‌کند.
- **Storage Node** — دادهٔ اشیا را به‌صورت محلی ذخیره می‌کند و وضعیت سلامت و ظرفیت خود را به Coordinator گزارش می‌دهد.
- **Web API** — رابط HTTP اشیا را ارائه می‌دهد و با Coordinator ارتباط برقرار می‌کند.

مخزن پروژه اسکریپت‌های PowerShell برای اجرا و توقف سرویس‌ها، اجرای تست‌ها، قالب‌بندی کد و آپلود و دانلود اشیا دارد.

## قابلیت‌ها

- اجرای جداگانهٔ Coordinator، Storage Node و Web API
- ثبت Storage Node و پایش وضعیت آن از طریق heartbeat
- رزرو فضای ذخیره‌سازی بر اساس کلید شیء، اندازهٔ درخواستی و تعداد replica
- انقضای رزرو و لغو آن
- آپلود و دانلود اشیا از طریق Web API
- ذخیره‌سازی مبتنی بر دیسک همراه با metadata
- اسکریپت‌های PowerShell برای توسعهٔ محلی و انتقال فایل

## معماری

```text
          Client / Application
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
             | Reservations
             | Object index
             +-------------+
                  |
          هماهنگی ذخیره‌سازی
                  |
                  v
             +-------------+
             | Storage Node|
             |   :19001    |
             | Object data |
             | Local disk  |
             +-------------+
```

اسکریپت `scripts/run.ps1` یک Coordinator، یک Storage Node با شناسهٔ `node-1` و Web API را روی همان سیستم اجرا می‌کند. برای گره‌های بیشتر باید شناسه، پورت، آدرس و پوشهٔ دادهٔ یکتا تنظیم شود.

## پیش‌نیازها

- نسخهٔ Go مشخص‌شده در [`go.mod`](../../go.mod) (توسعهٔ پروژه با Go 1.26.4 انجام شده است).
- Windows PowerShell برای اسکریپت‌های `.ps1`.
- محیط Windows برای گردش‌کار فعلی `run.ps1` و `stop.ps1`. کد Go ممکن است پشتیبانی‌های وابسته به سیستم‌عامل داشته باشد، اما این اسکریپت‌ها از فرمان‌ها و APIهای ویندوز استفاده می‌کنند.

## شروع سریع (Windows / PowerShell)

```powershell
git clone https://github.com/daniyelford/minigo.git
cd minigo
go mod download
```

### اجرای Minigo

از ریشهٔ مخزن اجرا کنید:

```powershell
.\scripts\run.ps1
```

این اسکریپت:
1. پوشه‌های دادهٔ Coordinator و Storage Node را در صورت نیاز ایجاد می‌کند.
2. پیش از اجرا، پاسخ‌گویی سرویس‌ها را بررسی می‌کند تا سرویس فعال دوباره اجرا نشود.
3. در صورت نیاز Coordinator را اجرا می‌کند و منتظر health endpoint آن می‌ماند.
4. در صورت نیاز Storage Node را اجرا می‌کند و منتظر health endpoint آن می‌ماند.
5. منتظر می‌ماند تا `node-1` در فهرست گره‌ها با وضعیت `online` ثبت شود.
6. در صورت نیاز Web API را اجرا می‌کند و آماده‌شدن آن را بررسی می‌کند.
7. آدرس سرویس‌ها و اطلاعات ظرفیت گره‌های ثبت‌شده را نمایش می‌دهد.

سرویس‌ها در پردازش‌های جداگانه و مخفی PowerShell اجرا می‌شوند.

### آدرس سرویس‌ها

| سرویس | آدرس |
|---|---|
| Coordinator | `http://localhost:19000` |
| Storage Node | `http://localhost:19001` |
| Web API | `http://localhost:18080` |

شناسهٔ پیش‌فرض گره `node-1` است. داده‌های Coordinator در `data/coordinator` و داده‌های گره در `data/nodes/node-1` ذخیره می‌شوند.

### توقف Minigo

```powershell
.\scripts\stop.ps1
```

اسکریپت توقف، پردازش‌های در حال گوش‌دادن روی پورت‌های `19000`، `19001` و `18080` را بررسی می‌کند. فقط پردازشی متوقف می‌شود که خط فرمان آن با الگوهای مربوط به Minigo مطابقت داشته باشد؛ برنامه‌های نامرتبطی که از این پورت‌ها استفاده می‌کنند نادیده گرفته می‌شوند.

> **نکته:** اسکریپت‌های اجرا و توقف مخصوص Windows PowerShell هستند و بدون تغییر برای Linux یا macOS طراحی نشده‌اند.

## APIهای HTTP

### بررسی سلامت سرویس‌ها

```powershell
Invoke-RestMethod http://localhost:19000/health
Invoke-RestMethod http://localhost:19001/health
Invoke-RestMethod http://localhost:18080/health
```

### دریافت فهرست گره‌ها

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

پاسخ شامل شناسه، آدرس، پوشهٔ داده، ظرفیت کل و آزاد، ظرفیت رزروشده و ثبت‌شده، وضعیت و زمان heartbeat است.

### ایجاد رزرو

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

پاسخ شامل اطلاعات رزرو و گره‌های انتخاب‌شده است. وضعیت رزرو تازه ایجادشده `pending` است و زمان انقضا نیز در پاسخ قرار دارد.

### لغو رزرو

```powershell
$reservationId = $reservation.reservation.id

Invoke-RestMethod `
    -Uri "http://localhost:19000/reservations/$reservationId" `
    -Method Delete
```

برای بررسی ظرفیت گره‌ها:

```powershell
Invoke-RestMethod http://localhost:19000/nodes |
    ConvertTo-Json -Depth 10
```

پس از پردازش لغو، ظرفیت رزروشده آزاد می‌شود و مقدار `reserved_bytes` به‌روزرسانی خواهد شد.

## آپلود و دانلود

ابتدا مطمئن شوید فایل `sample-upload.txt` در ریشهٔ مخزن وجود دارد.

### آپلود

```powershell
.\scripts\upload.ps1 `
    -File ".\sample-upload.txt" `
    -Key "integration-test/download-test.txt"
```

### دانلود

```powershell
.\scripts\download.ps1 `
    -Key "integration-test/download-test.txt" `
    -Output ".\data\downloads\download-test.txt"
```

بررسی محتوای فایل دانلودشده:

```powershell
Get-Content .\data\downloads\download-test.txt
```

### استفادهٔ مستقیم از Web API

مسیر آپلود شیء:

```text
PUT http://localhost:18080/objects/{object-key}
```

نمونه با `curl.exe`:

```powershell
curl.exe -X PUT `
    --data-binary "@sample-upload.txt" `
    "http://localhost:18080/objects/integration-test/direct-upload.txt"
```

برای دریافت شیء از مسیر متناظر استفاده می‌شود:

```text
GET http://localhost:18080/objects/{object-key}
```

## اسکریپت‌های توسعه

این اسکریپت‌ها را از ریشهٔ مخزن اجرا کنید:

| اسکریپت | کاربرد |
|---|---|
| `.\scripts\run.ps1` | اجرای Coordinator، Storage Node و Web API |
| `.\scripts\stop.ps1` | توقف پردازش‌های Minigo روی پورت‌های سرویس |
| `.\scripts\test.ps1` | اجرای گردش‌کار تست پروژه |
| `.\scripts\format.ps1` | قالب‌بندی فایل‌های Go |
| `.\scripts\upload.ps1` | آپلود فایل محلی |
| `.\scripts\download.ps1` | دانلود یک شیء |

همچنین می‌توانید مجموعهٔ تست Go را مستقیماً اجرا کنید:

```powershell
go test ./...
```

## ساختار پروژه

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

## نقشهٔ راه

نقشهٔ راه هم‌زمان با توسعهٔ پروژه تکامل پیدا می‌کند. گسترش تست‌های یکپارچهٔ چندگرهی، مشاهده‌پذیری عملیاتی و مستندات استقرار از زمینه‌های قابل توسعه هستند.

## مشارکت

گزارش خطا، پیشنهاد و Pull Request خوش‌آمد است. برای تغییرات بزرگ، بهتر است ابتدا یک Issue ایجاد کنید تا دربارهٔ راهکار پیشنهادی گفتگو شود.

## مجوز

در حال حاضر مجوزی در این مخزن مشخص نشده است. تا زمان افزودن مجوز، تمام حقوق برای دارندهٔ حق نشر محفوظ است.
