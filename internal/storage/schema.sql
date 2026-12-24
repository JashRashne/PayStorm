-- Safe to run again: setup applies this file on every start.

CREATE TABLE IF NOT EXISTS transactions (
    run_id         text        NOT NULL,
    transaction_id uuid        NOT NULL,
    account_id     text        NOT NULL,
    merchant_id    text        NOT NULL,
    currency       text        NOT NULL,
    amount_minor   bigint      NOT NULL CHECK (amount_minor > 0),
    event_time     timestamptz NOT NULL,
    rule_version   integer     NOT NULL,
    payload_hash   bytea       NOT NULL,
    decision       text        NOT NULL CHECK (decision IN ('ALLOW', 'REVIEW', 'BLOCK')),
    reasons        text[]      NOT NULL,
    accepted_at    timestamptz NOT NULL,
    decided_at     timestamptz NOT NULL,
    saved_at       timestamptz NOT NULL DEFAULT now(),
    -- The final guard against saving a payment twice.
    PRIMARY KEY (run_id, transaction_id)
);

-- An ID that came back with different content. The first version stays in
-- transactions, and the later one is kept here so that nothing disappears.
CREATE TABLE IF NOT EXISTS conflicts (
    kafka_partition integer     NOT NULL,
    kafka_offset    bigint      NOT NULL,
    run_id          text        NOT NULL,
    transaction_id  uuid        NOT NULL,
    message         jsonb       NOT NULL,
    recorded_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (kafka_partition, kafka_offset)
);

-- A searchable copy of the quarantine topic. The IDs are empty when the message
-- was too broken to read them.
CREATE TABLE IF NOT EXISTS quarantine (
    source_topic     text        NOT NULL,
    source_partition integer     NOT NULL,
    source_offset    bigint      NOT NULL,
    service          text        NOT NULL,
    reason           text        NOT NULL,
    content          bytea       NOT NULL,
    run_id           text,
    transaction_id   uuid,
    recorded_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source_topic, source_partition, source_offset)
);
CREATE INDEX IF NOT EXISTS quarantine_by_id ON quarantine (run_id, transaction_id);
