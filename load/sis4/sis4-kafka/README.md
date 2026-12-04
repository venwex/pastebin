# SIS #4 — Kafka: асинхронная статистика просмотров

## Что добавлено

Один успешный GET пасты создаёт событие просмотра. Считаем запросы, а не уникальных людей. Содержимое пасты в Kafka не отправляется: событие содержит версию, UUID события, short_code и viewed_at.

```mermaid
flowchart LR
    C[Клиент] --> A[REST: получить пасту]
    A --> R[Redis / PostgreSQL read replica]
    A -->|Событие просмотра| K[Kafka: paste.views.v1]
    K --> W[views-worker]
    W -->|Атомарная дедупликация и увеличение счётчика| P[(PostgreSQL primary)]
```

REST ждёт подтверждения отправки в Kafka, но не ждёт выполнения SQL consumer-ом. Именно обработка статистики асинхронная. Время отправки ограничено 1 секундой и родительским контекстом. Это может добавить задержку GET — ускорение заранее не обещаем.

Redis остаётся включённым, gRPC выключен. Primary, replica и четыре партиции ключей сохраняются. Дополнительный worker использует свой pgxpool максимум на 5 соединений к primary; у приложения остаются 50 primary + 20 replica.

## Запуск

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File "C:\Users\HUAWEI\Documents\ChatGPT\sis 2 highload\sis4-kafka\Start.ps1"
```

Скрипт проверяет отсутствие k6-pod, собирает локальную копию проекта, запускает Go-тесты при сборке, поднимает Kafka, создаёт топики и применяет новую миграцию. Затем запускает worker, переключает приложение на VIEW_MODE=kafka и обновляет конфигурацию мониторинга. Созданные образы, манифесты и исходники доступны локально; исходный репозиторий не перезаписывается. Для сдачи overlay, манифесты и обновлённые go.mod/go.sum надо затем перенести в репозиторий.

**Нагрузка автоматически НЕ запускается. Таблицы и старые результаты не очищаются.** В конце выполняется маленькая проверка: одна новая паста, один REST GET, затем одинаковое дополнительное событие дважды. Ожидаемый счётчик — 2, а не 3. Проверка также ждёт увеличения метрики duplicate, чтобы не объявить успех до обработки повторного сообщения.

Результаты проверки: checks/<дата-время>/result.json, database.txt, consumer-group.txt, worker-metrics.txt, pods.json.

## Три режима одинакового приложения

| VIEW_MODE | Работа после получения пасты |
|---|---|
| off | Статистика просмотров не записывается |
| sync | Та же запись события и увеличение счётчика выполняются в primary внутри запроса |
| kafka | REST отправляет событие, отдельный worker выполняет ту же операцию в primary |

Переключение без нагрузки:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File "C:\Users\HUAWEI\Documents\ChatGPT\sis 2 highload\sis4-kafka\Set-Mode.ps1" -Mode sync
```

Значения off/sync/kafka. Worker при переключении остаётся запущенным, чтобы обработать очередь. Для измерения выгоды асинхронной обработки сравнивать sync и kafka. Старый Redis baseline не содержит статистику, поэтому сравнение с ним показывает стоимость новой функциональности, а не чистый эффект Kafka.

## Доставка и повторная обработка

- Producer использует acks=all, одинаковый event_id сохраняется при внутренних повторах отправки. В стенде один broker, поэтому acks=all не означает наличие второй копии на другой машине.
- Consumer использует FetchMessage, затем SQL, затем CommitMessages. Автоматического подтверждения перед SQL нет.
- processed_view_events хранит обработанные event_id (PK). paste_view_counts хранит счётчик по short_code (PK).
- Один SQL CTE атомарно вставляет event_id и увеличивает счётчик только для нового события. Если запись уже была обработана, повторное сообщение не увеличивает счётчик.
- Если процесс завершится после SQL, но до commit offset, событие может прийти повторно: дедупликация защищает счётчик. Это доставка с возможными повторами и идемпотентный эффект в БД, не обещание end-to-end exactly-once.
- Ошибки БД повторяются для того же сообщения с задержкой и jitter; более поздние offsets не подтверждаются поверх неудачной записи. Ошибка commit завершает worker, Kubernetes его перезапускает.
- Невалидные события отправляются в paste.views.v1.dlq. Offset исходного события подтверждается только после успешной отправки в DLQ; сама DLQ может содержать повторы.
- Статистика некритичная: ошибка или таймаут отправки не ломает GET. При failed_or_unknown событие могло не попасть в Kafka либо попасть без полученного подтверждения. Это не точный счётчик потерянных событий. При остановке приложения до отправки событие тоже может потеряться. Transactional outbox не реализован.

## Kafka и хранение

Один apache/kafka:3.9.1 в KRaft combined broker/controller, без ZooKeeper. Два топика по три партиции, replication factor 1. PVC 5 GiB, retention 24 часа и 128 MiB на партицию, сегменты 32 MiB. Это учебный стенд, не отказоустойчивый кластер Kafka. При длительной остановке consumer события могут выйти за retention. Retention не является жёстким ограничением размера диска. Дедупликационная таблица пока не очищается автоматически.

Приложение и worker собраны с kafka-go v0.4.49. Зависимость и обновлённые go.mod/go.sum включены в образ в /app для переноса; исходники сборки — build/source-<дата>.

## Что смотреть

```powershell
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 get pods
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 logs deployment/views-worker --tail=50
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec kafka-0 -- /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group paste-views-v1
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec postgres-0 -- psql -U pastebin -d pastebin -c "SELECT * FROM paste_view_counts ORDER BY updated_at DESC LIMIT 10;"
```

LAG в consumer-groups — число сообщений, на которое подтверждённый offset отстаёт от конца партиции. Worker /livez показывает доступность HTTP-процесса, не доказательство обработки очереди; проверять lag и метрики.

Grafana сохраняет прежний дашборд и получает панели отправки событий, обработки consumer-ом, p95 времени до обработки и p95 отправки. Метрики:

- pastebin_view_submissions_total{mode,result}: accepted / failed_or_unknown.
- pastebin_view_processing_total{result}: applied / duplicate / db_error / fetch_error / dead_letter.
- pastebin_view_processing_delay_seconds: время от создания события до успешной обработки (только применённые события, не возраст ещё не обработанного хвоста).
- pastebin_view_submission_duration_seconds: время синхронного SQL либо подтверждения публикации.

## Следующий тест

Сначала подтвердить функциональную проверку. Потом подготовить сравнение sync/kafka с одинаковыми данными, Redis и нагрузкой; измерять не только p95/p99 REST, но и успешность публикации, lag и время полного опустошения очереди. Нельзя использовать прежний reset без учёта worker: старые сообщения после сброса испортят сравнение. До нагрузки нужно изолировать топик/группу каждого прогона либо полностью осушить предыдущую очередь и сбросить статистику контролируемо.

Kafka и мониторинг используют ресурсы того же компьютера. Их наличие не гарантирует больший RPS. Тест остановки consumer/брокера и HPA — последующие шаги.

## Проверка перед передачей

Локально на Go 1.26.8 прошли тесты internal/analytics и сборка cmd/api + cmd/views-worker. Проверены синтаксис PowerShell и JSON-манифестов. Живое развёртывание и интеграционная проверка Kafka/PostgreSQL в этой сессии не выполнялись; их запускает Start.ps1. Подробности в verification.txt, разрешённые зависимости в resolved-go.mod и resolved-go.sum.

Источники: [официальный образ Kafka](https://kafka.apache.org/39/getting-started/quickstart/), [явное подтверждение сообщений kafka-go](https://github.com/segmentio/kafka-go#explicit-commits).
