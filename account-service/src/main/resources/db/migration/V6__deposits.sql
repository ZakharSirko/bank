-- Поповнення рахунку оператором (каса, зарахування ззовні). Ідемпотентність: один Idempotency-Key на оператора.
CREATE TABLE deposits (
    id              UUID          PRIMARY KEY,
    account_id      UUID          NOT NULL REFERENCES accounts (id),
    amount          NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency        VARCHAR(3)    NOT NULL,
    comment         VARCHAR(200),
    created_by      UUID          NOT NULL,
    idempotency_key VARCHAR(100)  NOT NULL,
    request_hash    VARCHAR(64)   NOT NULL,
    created_at      TIMESTAMPTZ   NOT NULL,
    CONSTRAINT ux_deposits_idempotency UNIQUE (created_by, idempotency_key)
);

CREATE INDEX idx_deposits_account ON deposits (account_id, created_at DESC);
