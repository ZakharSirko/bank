CREATE TABLE outbox_events (
                               id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                               event_id       UUID         NOT NULL UNIQUE,
                               aggregate_type VARCHAR(50)  NOT NULL,
                               aggregate_id   VARCHAR(64)  NOT NULL,
                               event_type     VARCHAR(50)  NOT NULL,
                               topic          VARCHAR(100) NOT NULL,
                               payload        TEXT         NOT NULL,
                               created_at     TIMESTAMPTZ  NOT NULL,
                               published_at   TIMESTAMPTZ
);

-- частковий індекс: publisher читає лише неопубліковані, індекс лишається малим
CREATE INDEX idx_outbox_unpublished ON outbox_events (id) WHERE published_at IS NULL;