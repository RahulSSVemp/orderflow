-- Messages waiting to be sent to Kafka. Written in the same transaction as the business change.
CREATE TABLE outbox (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id   VARCHAR(64)  NOT NULL,
    topic        VARCHAR(100) NOT NULL,
    message_key  VARCHAR(64),
    body         TEXT         NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

-- Messages this service has already handled. The primary key is what stops a second handling.
CREATE TABLE processed_message (
    message_id   VARCHAR(64) PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Messages that failed every retry, copied from the dead-letter topic so they can be read and replayed.
CREATE TABLE dead_letter (
    id             BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    original_topic VARCHAR(100) NOT NULL,
    message_id     TEXT,
    message_key    TEXT,
    body           TEXT,
    error          TEXT,
    dlt_partition  INT          NOT NULL,
    dlt_offset     BIGINT       NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    replayed_at    TIMESTAMPTZ,
    UNIQUE (original_topic, dlt_partition, dlt_offset)
);
