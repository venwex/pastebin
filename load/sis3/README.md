# Воспроизведение SIS #3

Команды — PowerShell из корня репозитория `pastebin`. Нужны Docker Desktop, Goose и уже применённая настройка `DB_POOL_SIZE` в приложении. Скрипты разрешают 10 или 50 соединений записи; отдельный пул чтения — 20.

**Это разрушительный тест локальной учебной БД:** каждый вариант удаляет ВСЕ строки `pastes` и `paste_creation_keys` и заполняет по 100 000 тестовых записей. Для варианта с репликой удаляется только проверенный том `pastebin_postgres_replica_data`. Primary-том не удаляется. Перед тестом сохраните нужные данные; не запускайте параллельных клиентов. Нельзя использовать production.

## Первый запуск на новой машине

```powershell
docker compose -f docker-compose.yaml -f docker-compose.replica.yaml up -d postgres prometheus grafana
goose -dir ./internal/migrations postgres "postgres://pastebin:pastebin_local@localhost:5432/pastebin?sslmode=disable" up-to 20261031041229
```

Создать пользователя репликации один раз (если уже существует, повторно не создавайте):

```powershell
docker compose -f docker-compose.yaml -f docker-compose.replica.yaml exec -T postgres psql -U pastebin -d pastebin -c "CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'replica_local_password';"
docker compose -f docker-compose.yaml -f docker-compose.replica.yaml up -d --no-deps postgres-replica
docker compose -f docker-compose.yaml -f docker-compose.replica.yaml build app
docker pull grafana/k6:latest
```

Дождаться первоначальной синхронизации. Скрипт эксперимента ожидает существующий контейнер реплики, даже если он остановлен; защитная проверка тома рассчитана на имя проекта Compose `pastebin`. Каталог клона должен называться `pastebin`, без переопределения project name. Скрипт откажется удалять том с другим именем.

## Уже работающий стенд

Нельзя запускать обычный `docker compose up` для пересоздания primary после настройки реплики: используйте оба файла, иначе исчезнет переопределение `hba_file`.

Если последняя применённая миграция — `20261127180000_partition_creation_keys.sql`, вернуть обычную таблицу:

```powershell
docker compose -f docker-compose.yaml -f docker-compose.replica.yaml stop app postgres-replica
goose -dir ./internal/migrations postgres "postgres://pastebin:pastebin_local@localhost:5432/pastebin?sslmode=disable" status
goose -dir ./internal/migrations postgres "postgres://pastebin:pastebin_local@localhost:5432/pastebin?sslmode=disable" down-to 20261031041229
```

Не используйте `down-to`, если позже добавлены другие нужные миграции: проверьте status. Обратная миграция копирует актуальные ключи, но следующие нагрузочные команды всё равно очистят тестовые данные.

## Пять вариантов

```powershell
powershell -ExecutionPolicy Bypass -File .\load\sis3\experiment.ps1 -Variant pool10
powershell -ExecutionPolicy Bypass -File .\load\sis3\experiment.ps1 -Variant baseline
powershell -ExecutionPolicy Bypass -File .\load\sis3\experiment.ps1 -Variant replica
```

Каждая команда выполняется отдельно. Ошибка инфраструктуры требует остановки и исправления. Exit 99 k6 из-за dropped сохраняется как результат, не скрывается и не означает, что тест обязательно нужно перезапускать.

Для оставшихся вариантов:

```powershell
docker compose -f docker-compose.yaml -f docker-compose.replica.yaml stop app postgres-replica
goose -dir ./internal/migrations postgres "postgres://pastebin:pastebin_local@localhost:5432/pastebin?sslmode=disable" up-to 20261127180000
powershell -ExecutionPolicy Bypass -File .\load\sis3\experiment.ps1 -Variant partition
powershell -ExecutionPolicy Bypass -File .\load\sis3\experiment.ps1 -Variant combined
```

Скрипт не меняет схему сам, а проверяет её тип. `pool10/baseline/replica` требуют обычную таблицу, `partition/combined` — партиционированную. Схема меняется Goose, поэтому история миграций не расходится с экспериментом.

Нагрузка фиксирована: 1000 GET + 1000 CREATE в секунду, 60 секунд, по 200 VU. Прогрев 30 секунд только GET не изменяет данные. Каждый запуск создаёт отдельную папку; `-Repeat 2` помечает новый повтор, но сам по себе не запускает несколько повторов. Не меняйте тег/образ k6 между вариантами; сохранённый digest находится в условиях каждого прогона.

## Где результаты

- `results/controlled-<variant>-r<repeat>-<timestamp>/`: сырые JSON, условия, метрики и состояние до/после;
- `results/controlled-comparison.csv`: объединённая таблица завершённых прогонов;
- `results/controlled-report.html`: статические графики всех строк;
- `evidence/`: планы SQL, отдельно от итоговой серии.

```powershell
Start-Process .\load\sis3\results\controlled-report.html
```

Файлы с `measurement` относятся к замеру; `warmup` — к прогреву. Старые абсолютные пути в архивных per-run файлах отражают исходную машину; не запускайте архивный `routing.yaml` вручную. В итоговом CSV пути к архивным папкам относительные. Новый runner сам строит пути от текущего репозитория. Подготовленные до переноса версии скриптов и их SHA-256 сохранены в `evidence/executed-scripts/`; версия в корне `load/sis3` отличается переносимостью путей, не нагрузкой.

Предупреждения о dropped не превращаются в HTTP errors. `failed.rate=0` означает отсутствие проваленных проверок выполненных запросов; поле `failed.fails` в JSON Rate может показывать число false-значений и не является числом неудачных HTTP-запросов.

## EXPLAIN

GET:

```powershell
docker compose exec -T postgres psql -U pastebin -d pastebin -c "EXPLAIN (ANALYZE, BUFFERS) SELECT id, short_code, user_id, content, visibility, created_at, expires_at FROM pastes WHERE short_code='S3000001';"
```

Ключ идемпотентности (выбирается существующий детерминированный seed key):

```powershell
docker compose exec -T postgres psql -U pastebin -d pastebin -c "EXPLAIN (ANALYZE, BUFFERS) SELECT request_hash,result FROM paste_creation_keys WHERE idempotency_key=md5('sis3-key-S3000001')::uuid;"
```

Для диагностических SQL создания:

```powershell
Get-Content .\load\sis3\explain-create.sql -Raw | docker compose exec -T postgres psql -X -v ON_ERROR_STOP=1 -U pastebin -d pastebin
```

EXPLAIN ANALYZE действительно выполняет SQL; диагностический файл завершает транзакцию ROLLBACK. Он не измеряет COMMIT или ожидание соединения приложения. Запускайте отдельно от нагрузки.

## После тестов

Последний `combined` оставляет включённую реплику, партиционированную таблицу и контейнер приложения с временным routing override. Это состояние эксперимента, не доказанная оптимальная конфигурация. Все локальные пароли в Compose учебные. Не включайте в коммит `.env`, дампы и резервные копии исходников.
