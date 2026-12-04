\set ON_ERROR_STOP on
BEGIN;
TRUNCATE TABLE processed_view_events, paste_view_counts, paste_creation_keys, pastes;
CREATE TEMP TABLE seed_pastes AS
SELECT md5('sis3-paste-' || i)::uuid AS id,
       'S3' || lpad(i::text, 6, '0') AS short_code,
       (SELECT string_agg(md5('sis3-content-' || i || '-' || j), '' ORDER BY j) FROM generate_series(1,32) j) AS content,
       'public'::text AS visibility,
       timestamptz '2026-01-01 00:00:00+00' + (i % 180) * interval '1 day' AS created_at,
       CASE WHEN i % 5 = 0 THEN timestamptz '2026-09-01 00:00:00+00' + (i % 30) * interval '1 day'
            ELSE timestamptz '2030-01-01 00:00:00+00' + (i % 365) * interval '1 day' END AS expires_at
FROM generate_series(1,100000) i;
-- Abort on a collision instead of overwriting existing user data.
INSERT INTO pastes(id, short_code, user_id, content, visibility, created_at, expires_at)
SELECT id, short_code, NULL, content, visibility, created_at, expires_at FROM seed_pastes;
-- Seed represents storage for prior successful creations. Compute the same
-- SHA256 over compact JSON fields as the Go service (all content is ASCII).
INSERT INTO paste_creation_keys(idempotency_key, request_hash, result, created_at)
SELECT md5('sis3-key-' || s.short_code)::uuid,
       encode(sha256(convert_to('{"content":' || to_json(s.content)::text || ',"visibility":"public","expires_in":' || extract(epoch FROM s.expires_at-s.created_at)::bigint || '}', 'UTF8')), 'hex'),
       to_jsonb(p), s.created_at
FROM seed_pastes s JOIN pastes p ON p.id=s.id;
COMMIT;
ANALYZE pastes;
ANALYZE paste_creation_keys;
SELECT count(*) AS seeded_pastes FROM pastes WHERE short_code LIKE 'S3%';
