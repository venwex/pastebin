\set ON_ERROR_STOP on
\timing on
BEGIN;
SELECT gen_random_uuid() AS test_key, gen_random_uuid() AS paste_id, substr(md5(gen_random_uuid()::text),1,8) AS code \gset
SELECT string_agg(md5(gen_random_uuid()::text), '') AS content FROM generate_series(1,32) \gset
EXPLAIN (ANALYZE, BUFFERS, WAL)
INSERT INTO paste_creation_keys(idempotency_key, request_hash)
VALUES (:'test_key', repeat('a',64))
ON CONFLICT(idempotency_key) DO NOTHING;
EXPLAIN (ANALYZE, BUFFERS, WAL)
INSERT INTO pastes(id,short_code,user_id,content,visibility,created_at,expires_at)
VALUES (:'paste_id', :'code', NULL, :'content', 'public', now(), now()+interval '1 hour')
ON CONFLICT(short_code) DO NOTHING;
-- Prepare the result outside EXPLAIN so the UPDATE receives JSON like the app.
SELECT jsonb_build_object('id', :'paste_id', 'short_code', :'code', 'content', :'content', 'visibility','public', 'created_at',now(), 'expires_at',now()+interval '1 hour')::text AS saved_result \gset
EXPLAIN (ANALYZE, BUFFERS, WAL)
UPDATE paste_creation_keys SET result=:'saved_result'::jsonb WHERE idempotency_key=:'test_key';
ROLLBACK;
-- This probe does not measure pool wait or durable COMMIT.
