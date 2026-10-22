CREATE TABLE accounts (
    id           UUID          PRIMARY KEY,
    owner_id     UUID          NOT NULL,
    iban         VARCHAR(34)   NOT NULL UNIQUE,
    currency     VARCHAR(3)    NOT NULL,
    name         VARCHAR(100)  NOT NULL,
    balance      NUMERIC(19,4) NOT NULL DEFAULT 0 CHECK (balance >= 0),
    daily_limit  NUMERIC(19,2),
    status       VARCHAR(10)   NOT NULL,
    created_at   TIMESTAMPTZ   NOT NULL,
    updated_at   TIMESTAMPTZ   NOT NULL,
    version      BIGINT        NOT NULL DEFAULT 0
);

CREATE INDEX idx_accounts_owner_id ON accounts (owner_id);
CREATE INDEX idx_accounts_status   ON accounts (status);
