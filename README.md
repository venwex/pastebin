# Pastebin — SIS #4: масштабирование и устойчивость

Go-сервис для создания и чтения публичных паст. SIS #4: Kubernetes, Redis, Kafka, проверки отказов и HPA. В этих экспериментах используется REST; gRPC отключён. PostgreSQL primary, read replica и HASH-партиции таблицы ключей сохранены из SIS #3.

- [Отчёт с графиками и таблицами](load/sis4/report.html) — скачать/открыть локально в браузере.
- [Исходные доказательства](load/sis4/evidence) · [Все HTTP-измерения](load/sis4/results.json).
- [Предыдущие SIS #2 и #3, включая прежнюю архитектуру](README-SIS2-SIS3.md).

## Архитектура SIS4

```mermaid
flowchart LR
    C[k6 / клиент] --> K[Service app]
    K --> A[REST app: 1–2 pod, HPA по CPU]
    A --> R[(Redis: кеш паст)]
    A -->|CREATE и идемпотентность| P[(PostgreSQL primary)]
    A -->|GET при cache miss| D[(Read replica)]
    P -->|Асинхронная физическая репликация WAL| D
    A -->|Просмотр: подтверждённая отправка| Q[Kafka: 3 партиции]
    Q --> W[Один consumer]
    W -->|Событие + счётчик атомарно| P
    M[Prometheus] -->|GET /metrics| A
    M -->|GET /metrics| W
    G[Grafana] -->|PromQL| M
    MS[Metrics Server] --> H[HPA]
    H -->|Меняет число pod| A
```

Создание пасты и ключ идемпотентности записываются в primary одной транзакцией. GET сначала читает Redis, затем read replica; при отсутствии записи на реплике проверяется primary. Срок жизни кеша ограничен сроком жизни пасты. Ошибка Redis не запрещает чтение БД.

Каждый успешный GET создаёт событие просмотра с новым `event_id`. В режиме `sync` статистика сразу пишется в primary. В режиме `kafka` HTTP ожидает подтверждения брокера, а PostgreSQL обновляет consumer. Это счётчик запросов, не уникальных посетителей.

Consumer выполняет атомарную запись `processed_view_events` и увеличение `paste_view_counts`, затем подтверждает offset Kafka. Повторный `event_id` не увеличивает счётчик. После ошибки БД consumer повторяет обработку с задержкой и jitter; некорректные события отправляются в DLQ. Producer ограничен таймаутом и числом попыток. Ошибка отправки статистики не скрывает пасту: аналитика best effort, поэтому HTTP 200 не гарантирует доставку события. Transactional outbox не реализован.

## Что проверено

| Требование | Реализация и доказательство |
|---|---|
| Kubernetes | kind, Deployment/Service, StatefulSet/PVC для БД и Kafka, readiness/liveness |
| Кеш | Redis cache-aside; три прогона с кешем и три без кеша |
| Асинхронная обработка | Kafka + отдельный consumer статистики просмотров |
| Устойчивость | GET без Redis; GET при остановленном consumer; доставка после запуска; защита от повторного события |
| HPA | CPU target 60%, min=1/max=2; зафиксирован переход к двум готовым app pod |
| Нагрузка | k6: 900 GET/с + 100 CREATE/с, исходные JSON и результаты ниже |
| Bottleneck analysis | HTTP обслуживает поток, последовательный consumer накапливает очередь |

[Четыре успешные проверки](load/sis4/evidence/resilience/checks.json) · [Подтверждение HPA](load/sis4/evidence/hpa/hpa-describe.txt). Перезапуск локального кластера не является доказательством высокой доступности: брокер Kafka один, replication factor=1, автоматический failover PostgreSQL не реализован.

## Результаты и выводы

**Baseline → Redis:** по три повтора по 60 секунд, одинаковые исходные 100 000 паст, из них 80 000 активны; перед каждым прогоном сброс данных и Redis. Прогрев 30 секунд. Аналитика выключена. Все измерительные фазы без ошибок и dropped; в третьем прогреве baseline было 7 dropped. Redis дал 48,06–48,25% попаданий, но устойчивого ускорения GET не показал. Все повторы отдельно — в HTML; средний p99 из разных прогонов не вычислялся.

**Sync → Kafka:** один HTTP-прогон каждого режима, 60 секунд, Redis включён, одинаковые начальные данные. Запланированные три пары не завершены.

| Метрика | Sync | Kafka |
|---|---:|---:|
| GET p95, мс | 140,72 | 13,47 |
| GET p99, мс | 287,54 | 77,44 |
| CREATE p99, мс | 320,67 | 63,18 |
| GET dropped | 693 | 43 |
| HTTP-проверки с ошибкой | 0 | 0 |

Kafka уменьшила задержки в этом прогоне, но оба теста нарушили порог отсутствия dropped. Во время обработки очереди зафиксировано около 173 событий/с на одном интервале, при входящем потоке около 900 событий/с. Consumer читает, записывает и подтверждает сообщения последовательно. Отдельно стоимость БД и подтверждения offset не измерялась.

После восстановления кластера подтверждена доставка **всех 53 958 событий**, число просмотров совпало, lag=0. Непрерывное время обработки очереди не определено из-за перезапуска. Это подтверждение относится к конкретному прогону, не к гарантии отсутствия потерь вообще.

**HPA:** 120 секунд, Redis и Kafka включены. Выполнены 108 001 GET и 12 001 CREATE, ошибок и dropped нет.

| Операция | Успешных/с | p95, мс | p99, мс |
|---|---:|---:|---:|
| GET | 899,97 | 7,74 | 13,61 |
| CREATE | 100,00 | 67,06 | 148,43 |

HPA увеличил приложение с одного до двух готовых pod. Primary pool — 30 соединений на pod: до 60 для приложения плюс 5 для consumer; read pool — 20 на pod к реплике. До HPA primary pool был 50. Это лимиты переиспользуемых соединений, не число запросов в секунду.

Сразу после HPA-нагрузки очередь содержала **84 396 событий**. Финальная проверка 4 декабря 2026 в 22:49 (UTC+5) подтвердила **lag=0**, **161 962 обработанных события** и **161 962 просмотра**. Итог точно совпал с суммой: 53 958 событий Kafka-теста + 3 просмотра функциональных проверок + 108 001 просмотр HPA-теста. Накопленная очередь обработана; ограниченная скорость consumer проявилась задержкой статистики, а не недостачей в итоговом счётчике этого эксперимента. [Финальное доказательство](load/sis4/evidence/delivery-20261204-224931-588/result.json). Данные не сбрасывались, длительность и пул отличались: результат не доказывает величину ускорения именно от HPA. Уменьшение числа pod после нагрузки отдельно не проверено.

**Итог:** Redis сокращает обращения к БД, Kafka отделяет ответ HTTP от записи статистики, HPA масштабирует API. Ограничением остаётся один последовательный consumer. Возможные следующие эксперименты — несколько consumer в одной группе (до числа партиций) и пакетная обработка. Они не выполнены и их ускорение не заявляется.

## Где находится код SIS4

SIS4 поставляется как воспроизводимый набор сборки в `load/sis4`. Скрипты копируют основное приложение во временный build-каталог и накладывают изменения; корневой Go-код SIS2/3 при этом не переписывается.

- `sis4-step1/patch/app.go` — REST-only переключатель и health endpoints.
- `sis4-kafka/overlay/internal/analytics` — producer, consumer, дедупликация, метрики и тесты.
- `sis4-kafka/overlay/cmd/views-worker` — отдельный процесс consumer.
- `sis4-kafka/overlay/internal/migrations` — две таблицы аналитики.
- `sis4-step1/*.json`, `sis4-kafka/*.json` — Kubernetes-манифесты.
- `hpa.json` — проверенная конфигурация HPA; `sis4-final/Run.ps1` устанавливает Metrics Server и проверяет масштабирование.

## Запуск и демонстрация

Нужны Docker Desktop, kind, kubectl, PowerShell; Docker должен иметь достаточно памяти для локального кластера. Все команды ниже — из корня репозитория.

На уже работающем стенде не нужно повторять нагрузку:

```powershell
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 get pods
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 get hpa
Start-Process .\load\sis4\report.html
powershell -NoProfile -ExecutionPolicy Bypass -File .\load\sis4\Check-Delivery.ps1
```

Grafana: в отдельном терминале `kubectl --context kind-pastebin-sis4 -n pastebin-sis4 port-forward svc/grafana 13000:3000`, открыть http://localhost:13000. Prometheus: аналогично `port-forward svc/prometheus 19091:9090`, открыть http://localhost:19091. REST: http://localhost:18080. Prometheus собирает `/metrics`; Grafana запрашивает Prometheus. HPA получает CPU через Metrics Server, а не из этих графиков Grafana.

Для воспроизведения с нового кластера:

```powershell
$repo = (Get-Location).Path
powershell -NoProfile -ExecutionPolicy Bypass -File .\load\sis4\sis4-step1\Start.ps1 -Repository $repo
powershell -NoProfile -ExecutionPolicy Bypass -File .\load\sis4\sis4-baseline\Run.ps1 -ResetTestData
powershell -NoProfile -ExecutionPolicy Bypass -File .\load\sis4\sis4-redis\Start.ps1 -ResetTestData
powershell -NoProfile -ExecutionPolicy Bypass -File .\load\sis4\sis4-kafka\Start.ps1 -Repository $repo
powershell -NoProfile -ExecutionPolicy Bypass -File .\load\sis4\sis4-kafka-load\Run.ps1 -ResetTestData
powershell -NoProfile -ExecutionPolicy Bypass -File .\load\sis4\sis4-final\Run.ps1
```

`-ResetTestData` действительно удаляет тестовые записи SIS4. Это длительное воспроизведение, а не быстрая демонстрация. Скрипты сохраняют результаты даже при превышении порогов. При старой незавершённой очереди заключительный скрипт останавливается до новой нагрузки. Историческое ожидаемое число 53 958 применимо только к сохранённому topic исходного эксперимента.

Скрипты сборки проверяют хеш исходного `internal/app/app.go`; после изменения этого файла нужно актуализировать overlay, а не отключать проверку. Локальные пароли в манифестах предназначены только для учебного кластера.
