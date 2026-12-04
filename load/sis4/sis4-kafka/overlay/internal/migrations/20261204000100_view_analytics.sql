-- +goose Up
CREATE TABLE processed_view_events (
 event_id UUID PRIMARY KEY,
 short_code VARCHAR(8) NOT NULL,
 viewed_at TIMESTAMPTZ NOT NULL,
 processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE paste_view_counts (
 short_code VARCHAR(8) PRIMARY KEY,
 views BIGINT NOT NULL CHECK (views >= 0),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE paste_view_counts;
DROP TABLE processed_view_events;
