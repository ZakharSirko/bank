CREATE TABLE transfers (
    id                     UUID          PRIMARY KEY,
    idempotency_key        VARCHAR(100)  NOT NULL UNIQUE,
    source_account_id      UUID          NOT NULL,
    destination_account_id UUID          NOT NULL,
    amount                 NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency               VARCHAR(3)    NOT NULL CHECK (currency IN ('UAH', 'USD', 'EUR')),
    description            VARCHAR(140),
    status                 VARCHAR(20)   NOT NULL CHECK (status IN (
                               'FRAUD_CHECK', 'MANUAL_REVIEW', 'RESERVING', 'CREDITING', 'COMPLETING',
                               'COMPENSATING', 'COMPLETED', 'REJECTED', 'FAILED', 'ACTION_REQUIRED')),
    reason                 VARCHAR(100),
    attempts               INTEGER       NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_retry_at          TIMESTAMPTZ,
    created_at             TIMESTAMPTZ   NOT NULL,
    updated_at             TIMESTAMPTZ   NOT NULL,
    version                BIGINT        NOT NULL DEFAULT 0,
    CONSTRAINT chk_transfers_distinct_accounts CHECK (source_account_id <> destination_account_id)
);

CREATE INDEX idx_transfers_source_created      ON transfers (source_account_id, created_at DESC);
CREATE INDEX idx_transfers_destination_created ON transfers (destination_account_id, created_at DESC);
CREATE INDEX idx_transfers_status              ON transfers (status);
-- сканер повторів читає лише перекази, що чекають відповіді учасника
CREATE INDEX idx_transfers_retry_due           ON transfers (next_retry_at) WHERE next_retry_at IS NOT NULL;

-- Журнал переходів саги: аудит і джерело для відображення ходу виконання
CREATE TABLE transfer_history (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transfer_id UUID        NOT NULL REFERENCES transfers (id),
    from_status VARCHAR(20),
    to_status   VARCHAR(20) NOT NULL,
    reason      VARCHAR(100),
    occurred_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_transfer_history_transfer ON transfer_history (transfer_id, id);
