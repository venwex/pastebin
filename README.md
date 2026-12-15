# High-Load Pastebin

A Go backend for creating and retrieving public text snippets, built as a systems-engineering project to explore scalability, reliability, and performance trade-offs through reproducible local experiments.

**Stack:** Go, PostgreSQL, Redis, Kafka, Docker, Kubernetes (kind), Prometheus, Grafana, k6.

## Performance at a glance

The final local Kubernetes experiment (SIS #4, December 2026) sustained **1,000 scheduled HTTP requests/s for 120 seconds** with Redis and Kafka enabled, and the API scaled from one to two ready pods.

| Metric | GET | CREATE |
| --- | ---: | ---: |
| Successful requests | 108,001 | 12,001 |
| Successful requests/s | 899.97 | 100.00 |
| p95 latency | 7.74 ms | 67.06 ms |
| p99 latency | 13.61 ms | 148.43 ms |
| Failed HTTP checks | 0 | 0 |
| Dropped iterations | 0 | 0 |

**Evidence:** [k6 measurement](load/sis4/evidence/hpa/measurement-compact.json) · [HPA events](load/sis4/evidence/hpa/hpa-describe.txt) · [All HTTP results](load/sis4/results.json) · [Final report](load/sis4/report.html) (download and open locally).

These are local benchmark results, not a production SLA or a capacity guarantee. HTTP throughput and asynchronous event-processing throughput are separate metrics.

## Architecture

The following diagram describes the SIS #4 experiment. The benchmark uses REST; gRPC is disabled in this configuration.

```mermaid
flowchart LR
    C["HTTP client / k6"] --> S["Kubernetes Service"]
    S --> A["Go REST API (1–2 pods)"]
    A -->|Cache lookup| R[("Redis")]
    A -->|Create + idempotency| P[("PostgreSQL primary")]
    A -->|GET on cache miss| D[("Read replica")]
    A -->|Not found on replica| P
    P -->|Async WAL replication| D
    A -->|View event; waits for broker ACK| Q["Kafka (3 partitions)"]
    Q --> W["Sequential views worker"]
    W -->|Atomic deduplication + increment| P
    W -->|Invalid events| L["Dead-letter topic"]
    M["Prometheus"] -->|Scrape metrics| A
    M -->|Scrape metrics| W
    G["Grafana"] --> M
    MS["Metrics Server"] --> H["CPU-based HPA"]
    H -->|Scale deployment| A
```

## Engineering decisions

| Area | Implementation and trade-off |
| --- | --- |
| Transactional idempotency | The paste, request hash, idempotency key and saved response are handled in a primary database transaction. Reusing a key with a different request hash returns a conflict. |
| Read scaling | Asynchronous PostgreSQL physical replication and separate connection pools. A replica miss falls back to the primary; this is not automatic failover or a general strong-consistency guarantee. |
| Partitioning | HASH partitioning of the idempotency-key table; the paste table itself is not described as partitioned. |
| Caching | Redis cache-aside; cache TTL is bounded by paste expiration. Database reads remain available when Redis fails. |
| Event processing | Each successful GET creates a unique view event. In sync mode the primary is updated directly; in Kafka mode the API waits for a broker acknowledgement and a separate worker updates the database. |
| Deduplication | A single SQL statement inserts the processed event ID and increments the counter atomically. Kafka offsets are committed afterward; replay does not increment the same event twice. |
| Fault handling | The worker retries database errors with jitter, routes malformed events to a dead-letter topic, and does not advance to a later offset after a failed commit. |
| Observability | Prometheus metrics for API and worker; Grafana queries Prometheus. CPU-based HPA uses Metrics Server, independently of Grafana. |

Relevant implementation: [repository](internal/repository/repository.go), [migrations](internal/migrations), [analytics store](load/sis4/sis4-kafka/overlay/internal/analytics/analytics.go), [Kafka worker logic](load/sis4/sis4-kafka/overlay/internal/analytics/kafka.go).

## Experiments and findings

### Redis: controlled comparison

Three 60-second runs per variant, using identical initial data (100,000 pastes, 80,000 active), reset data/cache, and a 30-second warm-up. Analytics was disabled. Measurement phases had no HTTP errors or dropped iterations; the third baseline warm-up had seven dropped iterations.

Redis achieved a 48.06–48.25% hit rate but did not consistently improve GET latency. Individual results are retained in the [report](load/sis4/report.html); p99 values from separate runs were not averaged.

### Synchronous analytics vs Kafka

One completed 60-second HTTP measurement per mode, with Redis enabled and matching initial data. The planned three pairs were not completed.

| Metric | Sync | Kafka |
| --- | ---: | ---: |
| GET p95 | 140.72 ms | 13.47 ms |
| GET p99 | 287.54 ms | 77.44 ms |
| CREATE p99 | 320.67 ms | 63.18 ms |
| Dropped GET iterations | 693 | 43 |
| Failed HTTP checks | 0 | 0 |

Kafka reduced latency in this comparison, but both runs missed the zero-dropped-iterations threshold. The single sequential worker processed approximately 173 events/s during one observed interval versus about 900 incoming events/s. Database-write and offset-commit costs were not isolated.

After cluster recovery, the experiment verified delivery of all 53,958 events and zero lag. The restart prevented a continuous measurement of queue-drain time.

### Kubernetes autoscaling and queue recovery

The final 120-second HPA run is summarized at the top of this README. CPU target: 60%; replica range: 1–2. The primary connection pool was limited to 30 per API pod (plus five for the worker), and the read pool to 20 per API pod. The earlier primary pool limit was 50, so the comparison does not isolate the effect of HPA.

Immediately after the load test, 84,396 events remained queued. The [final delivery check](load/sis4/evidence/delivery-20261204-224931-588/result.json) recorded:

- Kafka lag: 0
- Processed events: 161,962
- Recorded views: 161,962

The total includes the earlier Kafka run, three functional-check views and the HPA run. This confirms the observed final count for the experiment, not a universal no-loss guarantee.

[Resilience checks](load/sis4/evidence/resilience/checks.json) cover Redis unavailability, worker shutdown/recovery and repeated event handling.

## Reproduce the local experiments

Prerequisites: Docker Desktop, kind, kubectl and PowerShell, with enough Docker resources for the local cluster.

SIS #4 builds a temporary copy of the base application and applies overlays; it does not replace the root SIS #2/3 implementation. The build verifies the original application source hash.

From the repository root, on a fresh test cluster:

```powershell
$repo = (Get-Location).Path
powershell -NoProfile -ExecutionPolicy Bypass -File ./load/sis4/sis4-step1/Start.ps1 -Repository $repo
powershell -NoProfile -ExecutionPolicy Bypass -File ./load/sis4/sis4-baseline/Run.ps1 -ResetTestData
powershell -NoProfile -ExecutionPolicy Bypass -File ./load/sis4/sis4-redis/Start.ps1 -ResetTestData
powershell -NoProfile -ExecutionPolicy Bypass -File ./load/sis4/sis4-kafka/Start.ps1 -Repository $repo
powershell -NoProfile -ExecutionPolicy Bypass -File ./load/sis4/sis4-kafka-load/Run.ps1 -ResetTestData
powershell -NoProfile -ExecutionPolicy Bypass -File ./load/sis4/sis4-final/Run.ps1
```

**Warning:** `-ResetTestData` deletes benchmark data. Use an isolated disposable test environment. The scripts retain measurements even when thresholds fail. The final script stops before a new run if an earlier queue has not drained. Historical expected counts apply only to the original experiment topic.

For an already running SIS #4 cluster, inspect the deployment and results without repeating the benchmark:

```powershell
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 get pods
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 get hpa
Start-Process ./load/sis4/report.html
powershell -NoProfile -ExecutionPolicy Bypass -File ./load/sis4/Check-Delivery.ps1
```

| Interface | Local address |
| --- | --- |
| REST API | http://localhost:18080 |
| Grafana | http://localhost:13000 |
| Prometheus | http://localhost:19091 |

Run the following port-forward commands in separate terminals when needed:

```sh
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 port-forward svc/grafana 13000:3000
kubectl --context kind-pastebin-sis4 -n pastebin-sis4 port-forward svc/prometheus 19091:9090
```

## Repository guide

| Path | Purpose |
| --- | --- |
| `cmd/`, `internal/`, `proto/` | Base Go application, persistence, REST/gRPC interfaces |
| `load/sis4/sis4-step1/` | REST-only patch, cluster and database manifests |
| `load/sis4/sis4-kafka/overlay/` | Analytics producer, worker, migrations and tests |
| `load/sis4/sis4-final/`, `load/sis4/hpa.json` | HPA experiment and configuration |
| `load/sis4/evidence/` | Raw benchmark and resilience evidence |
| [Earlier experiments (SIS #2/3)](README-SIS2-SIS3.md) | Previous architecture and performance work |

## Limitations and next steps

- View analytics is best-effort: HTTP 200 does not guarantee that a view event was accepted by Kafka. A transactional outbox is not implemented.
- Kafka has one broker and replication factor 1; PostgreSQL has no automatic failover. The local setup is not a highly available production cluster.
- One sequential worker remains the bottleneck. Multiple consumers (up to the partition count) and batch processing are possible next experiments, not implemented improvements.
- HPA scale-down was not separately verified. The reported benchmark is a single final local run, not an isolated proof of HPA speedup.
- Local manifest credentials are for disposable development environments only. Never reuse them in a real deployment.
