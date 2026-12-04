# SIS #4: перенос в Kubernetes

## Что готово

- Отдельный kind-кластер и namespace pastebin-sis4; один pod REST-приложения.
- GRPC_ENABLED=false: gRPC-сервер действительно не запускается, не просто скрыт порт. Старый gRPC-код сохраняется для SIS #2.
- PostgreSQL 17 primary + одна физическая потоковая асинхронная read replica, отдельные PVC по 5 GiB.
- Все три миграции: четыре HASH-партиции paste_creation_keys, обычная pastes с прежними индексами.
- Пулы приложения: primary 50, read replica 20. Не масштабировать без пересмотра общего бюджета соединений!
- Redis запущен, CACHE_ENABLED=false. Позже его включим отдельным экспериментом.
- Prometheus собирает каждый pod приложения через Kubernetes discovery, Grafana уже содержит источник Prometheus и дашборд SIS4 — REST baseline.
- Kafka и HPA пока отсутствуют.

## Запуск

Из этой сессии Docker API возвращает Permission denied. Выполнить у себя после запуска Docker Desktop (Linux containers):

~~~powershell
powershell -ExecutionPolicy Bypass -File "C:\Users\HUAWEI\Documents\ChatGPT\sis 2 highload\sis4-step1\Start.ps1"
~~~

Скрипт создаёт кластер только если его нет. Собирает локальную копию проекта с изменённым app.go, запускает миграции, primary, replica, REST и мониторинг. Проверяет обычное создание, идемпотентный повтор, GET, streaming/async на primary и появление новой пасты непосредственно на standby.

Исходный репозиторий НЕ меняется: patch/app.go применяется к копии в build/source-<время>. Если оригинальный app.go изменился, скрипт остановится вместо применения устаревшей копии. Для сдачи изменение app.go и манифесты затем нужно перенести в репозиторий. Сборка сохраняется для проверки. Старые Compose-тома и результаты SIS #3 не затрагиваются.

Новая БД имеет ту же схему, но старые записи автоматически НЕ импортируются. Повторный запуск сохраняет её данные. Встроенная проверка добавляет одну пасту; seed/reset для нагрузочного baseline будет отдельным следующим шагом. Если уже был создан старый кластер первого варианта, его HTTP-порт остаётся совместимым; новые панели открываются через port-forward.

## Что открыть

REST: http://localhost:18080/api/v1/pastes/<short_code>
Метрики: http://localhost:18080/metrics

В двух отдельных терминалах (оставить открытыми):

~~~powershell
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 port-forward svc/prometheus 19091:9090
~~~

~~~powershell
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 port-forward svc/grafana 13000:3000
~~~

Prometheus: http://localhost:19091 — Targets должен показывать приложение UP.
Grafana: http://localhost:13000 — на новой БД вход admin/admin с предложением смены пароля; Dashboards → SIS4 — REST baseline.
Это серверные метрики. Клиентские p95/p99 и dropped k6 появятся после адаптации нагрузочного сценария. Без запросов графики rate/percentile могут быть пустыми.

## Проверка

~~~powershell
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 get pods,svc,pvc
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 logs deployment/app --tail=40
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec postgres-0 -- psql -U pastebin -d pastebin -c "SELECT application_name,state,sync_state,replay_lag FROM pg_stat_replication;"
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 exec postgres-replica-0 -- psql -U pastebin -d pastebin -c "SELECT pg_is_in_recovery(); SELECT * FROM pg_partition_tree('paste_creation_keys');"
~~~

Ожидается: gRPC disabled, Cache disabled; streaming / async; pg_is_in_recovery = true; родитель и четыре дочерние партиции.

## Решения и ограничения

- /livez проверяет, что HTTP-сервер отвечает; /readyz проверяет доступность обоих пулов с общим таймаутом 1 секунда. Readiness не доказывает отсутствие replication lag. Неудачный readiness исключает pod из Service; liveness не зависит от PostgreSQL, чтобы не перезапускать приложение только из-за отказа БД.
- Slot sis4_replica удерживает WAL. max_slot_wal_keep_size=1GB ограничивает удержание при checkpoint, но не является жёстким лимитом размера диска. Если реплика слишком долго отстаёт, slot может стать непригоден: понадобится новая копия. Автоматического failover и автоматического восстановления из такой ситуации нет.
- Prometheus хранит историю до 3 дней / 1 GB на PVC; Grafana также использует PVC. Локальные тома живут внутри узла kind: удаление кластера не является сохранением данных или резервным копированием.
- Requests CPU: приложение 500m, каждая БД 500m, Redis/Prometheus/Grafana по 100m. CPU limits не заданы. Память: приложение 512 MiB, каждая БД 1 GiB, Redis 256 MiB, Prometheus/Grafana 512 MiB каждый. Это начальные параметры, не результат подбора.
- Все pod на одной машине; отказ машины и реальное увеличение ресурсов пока не проверяются. Пароли в Secret-манифесте учебные, открытым текстом. Снаружи доступ к REST привязан к localhost.
- Исходный k6 использует host.docker.internal:8080. Не запускать его без адаптации — он попадёт в старый Compose. Для будущего HPA k6 будет обращаться к Kubernetes Service, не к port-forward отдельного pod.

## Статус проверки

Проверены синтаксис PowerShell/JSON и формат Go. Сборка образов и работа в Kubernetes из этой сессии не проверены: Docker API недоступен. Локальный Go 1.23.5 старее go.mod 1.26.8, поэтому сборка предусмотрена в Docker на Go 1.26.

Документация: [PostgreSQL streaming и slots](https://www.postgresql.org/docs/17/warm-standby.html), [Prometheus discovery](https://prometheus.io/docs/prometheus/latest/configuration/configuration/).
