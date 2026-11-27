-- +goose Up
ALTER TABLE paste_creation_keys RENAME TO paste_creation_keys_old;

CREATE TABLE paste_creation_keys (
    idempotency_key UUID NOT NULL,
    request_hash TEXT NOT NULL,
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT paste_creation_keys_partitioned_pkey PRIMARY KEY (idempotency_key)
) PARTITION BY HASH (idempotency_key);

CREATE TABLE paste_creation_keys_p0 PARTITION OF paste_creation_keys FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE paste_creation_keys_p1 PARTITION OF paste_creation_keys FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE paste_creation_keys_p2 PARTITION OF paste_creation_keys FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE paste_creation_keys_p3 PARTITION OF paste_creation_keys FOR VALUES WITH (MODULUS 4, REMAINDER 3);

INSERT INTO paste_creation_keys (idempotency_key, request_hash, result, created_at)
SELECT idempotency_key, request_hash, result, created_at FROM paste_creation_keys_old;

DROP TABLE paste_creation_keys_old;

-- +goose Down
ALTER TABLE paste_creation_keys RENAME TO paste_creation_keys_partitioned;

CREATE TABLE paste_creation_keys (
    idempotency_key UUID PRIMARY KEY,
    request_hash TEXT NOT NULL,
    result JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO paste_creation_keys (idempotency_key, request_hash, result, created_at)
SELECT idempotency_key, request_hash, result, created_at FROM paste_creation_keys_partitioned;

DROP TABLE paste_creation_keys_partitioned;