\set ON_ERROR_STOP on
\timing on
SELECT version();
SELECT now();
\d+ pastes
\d+ paste_creation_keys
SELECT indexname, indexdef FROM pg_indexes WHERE tablename IN ('pastes','paste_creation_keys');
SELECT count(*) AS total, count(*) FILTER (WHERE expires_at <= now()) AS expired FROM pastes;
SELECT pg_size_pretty(pg_total_relation_size('pastes')) AS pastes_size, pg_size_pretty(pg_total_relation_size('paste_creation_keys')) AS keys_size;
SHOW shared_buffers;
SHOW work_mem;
SHOW max_connections;
EXPLAIN (ANALYZE, BUFFERS) SELECT id, short_code, user_id, content, visibility, created_at, expires_at FROM pastes WHERE short_code='S3000001';
EXPLAIN (ANALYZE, BUFFERS) SELECT request_hash, result FROM paste_creation_keys WHERE idempotency_key=md5('sis3-key-S3000001')::uuid;
-- Candidate cleanup workload, read-only: no rows are deleted.
EXPLAIN (ANALYZE, BUFFERS) SELECT id FROM pastes WHERE expires_at <= now() ORDER BY expires_at LIMIT 1000;
