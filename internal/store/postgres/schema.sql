-- Idempotent schema: safe to apply on every start.

CREATE TABLE IF NOT EXISTS accounts (
    account_id text   PRIMARY KEY,
    balance    bigint NOT NULL CHECK (balance >= 0)
);

CREATE TABLE IF NOT EXISTS transactions (
    tx_id      text   PRIMARY KEY,
    account_id text   NOT NULL REFERENCES accounts (account_id),
    authorized bigint NOT NULL CHECK (authorized > 0),
    reversed   bigint NOT NULL DEFAULT 0 CHECK (reversed >= 0 AND reversed <= authorized),
    status     text   NOT NULL
);

CREATE SEQUENCE IF NOT EXISTS events_seq;

-- events.account_id is deliberately not a foreign key: events for unknown
-- accounts are stored and then rejected.
CREATE TABLE IF NOT EXISTS events (
    event_id     text        PRIMARY KEY,
    seq          bigint      NOT NULL UNIQUE DEFAULT nextval('events_seq'),
    type         text        NOT NULL,
    account_id   text        NOT NULL,
    tx_id        text        NOT NULL,
    amount       bigint      NOT NULL,
    ts           timestamptz NOT NULL,
    status       text        NOT NULL,
    reason       text        NOT NULL DEFAULT '',
    field        text        NOT NULL DEFAULT '',
    partial      boolean     NOT NULL DEFAULT false,
    remaining    bigint      NOT NULL DEFAULT 0,
    received_at  timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz
);

-- The worker only ever scans what is still waiting.
CREATE INDEX IF NOT EXISTS events_pending_seq_idx ON events (seq) WHERE status = 'RECEIVED';
