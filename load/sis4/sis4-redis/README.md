# SIS #4 — Redis

Запуск после завершённого baseline:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File "C:\Users\HUAWEI\Documents\ChatGPT\sis 2 highload\sis4-redis\Start.ps1" -ResetTestData
```

Скрипт проверяет Redis, сохраняет предыдущую конфигурацию Deployment, включает CACHE_ENABLED=true, ждёт обновления pod и проверяет сообщение Connected to Redis. Затем запускает три повтора: 30 секунд GET-прогрева и 60 секунд измерения при 900 GET/с + 100 CREATE/с. Код приложения и его образ не меняются. Kafka пока не добавлена.

**Каждый повтор очищает две таблицы тестовой БД SIS #4 и Redis DB 0.** Сначала приложение останавливается, затем восстанавливаются те же 100 000 паст и ключей, реплика догоняет primary, кеш очищается, приложение запускается заново. Старый Compose и сохранённый baseline не изменяются.

Нагрузка load.js идентична baseline: равномерные чтения из 80 000 активных паст, новый idempotency key при CREATE. TTL кеша остаётся 5 минут (не дольше срока жизни пасты), Redis maxmemory 128 MiB / allkeys-lru. После 30 секунд кеш прогрет лишь частично: это тот же по длительности прогрев, а не обещание 100% hit rate. Популярные пасты можно проверить позднее отдельным сценарием, но не смешивать его с этим сравнением.

## Результаты

Новая папка: sis4-redis/results/redis-<дата-время>/.

- report.html и comparison.csv: клиентские p95/p99, успешный RPS, ошибки, dropped, отдельно каждый повтор.
- repeat-N/cache-summary.json: прирост keyspace_hits, keyspace_misses, evicted_keys, expired_keys за измерение; hit_ratio = hits / (hits + misses).
- before/after-redis-stats.txt, redis-memory.txt и redis-commands.txt: исходные встроенные метрики Redis. Это не новые счётчики приложения; Redis общий только для данного учебного стенда.
- before/after-metrics.txt: серверные метрики. Прирост pastebin_read_stage_duration_seconds_count со stage=query показывает количество попыток SQL-чтения через репозиторий; читать отдельно read_pool и primary_fallback.
- Остальные JSON, логи, состояния репликации и условия сохраняются как у baseline. Ошибочные повторы не скрываются.

Сравниваем все три повтора с sis4-baseline/results/baseline-20261204-112443-551, а не только лучшие значения. У baseline третьего повтора было 7 dropped на прогреве; все три основных замера завершились без ошибок и пропусков.

Hit/miss сам по себе не доказывает ускорение. Проверяем вместе задержки GET, число SQL-чтений, ошибки, фактический RPS и вытеснения Redis. Кеш может уменьшить нагрузку на БД, но не улучшить клиентскую задержку, если исходное чтение уже быстрое.

## Вернуть кеш в выключенное состояние

```powershell
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 set env deployment/app CACHE_ENABLED=false
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 rollout status deployment/app --timeout=180s
```

Start.ps1 из sis4-step1 тоже возвращает кеш в false при повторном применении app.json. Во время эксперимента его не запускать.

## Дальше — Kafka

После сохранения сравнения Redis добавляем статистику просмотров: сначала синхронную обработку, затем Kafka producer/consumer для той же задачи. Фиксируем семантику доставки, повторы/дедупликацию и измеряем задержку обработки и backlog. Не добавляем Kafka между замерами одной серии Redis.
