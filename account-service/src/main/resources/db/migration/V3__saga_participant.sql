-- Account Service як учасник саги переказу (команди з account.commands, відповіді в account.replies).

-- Зарезервовані (утримані) кошти. Доступний залишок = balance - reserved.
ALTER TABLE accounts ADD COLUMN reserved NUMERIC(19,4) NOT NULL DEFAULT 0;
ALTER TABLE accounts ADD CONSTRAINT chk_accounts_reserved CHECK (reserved >= 0 AND reserved <= balance);

-- Резерв під конкретний переказ. Один переказ - один резерв (на рахунку відправника).
-- RELEASED без попереднього RESERVED - "надгробок": ReleaseFunds прийшла раніше за ReserveFunds
-- (таймаут резерву в оркестраторі), і запізнілий резерв уже не має виконатися.
-- Без FK на accounts: надгробок можливий і для неіснуючого рахунку.
CREATE TABLE fund_reservations (
    transfer_id UUID          PRIMARY KEY,
    account_id  UUID          NOT NULL,
    amount      NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency    VARCHAR(3)    NOT NULL,
    status      VARCHAR(10)   NOT NULL CHECK (status IN ('RESERVED', 'CONFIRMED', 'RELEASED')),
    created_at  TIMESTAMPTZ   NOT NULL,
    updated_at  TIMESTAMPTZ   NOT NULL
);

CREATE INDEX idx_fund_reservations_active ON fund_reservations (account_id) WHERE status = 'RESERVED';

-- Ledger: незмінні проводки, що реально змінили баланс. Джерело подій transaction.events.
CREATE TABLE ledger_entries (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    account_id    UUID          NOT NULL REFERENCES accounts (id),
    transfer_id   UUID          NOT NULL,
    direction     VARCHAR(6)    NOT NULL CHECK (direction IN ('DEBIT', 'CREDIT')),
    amount        NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency      VARCHAR(3)    NOT NULL,
    balance_after NUMERIC(19,4) NOT NULL,
    booked_at     TIMESTAMPTZ   NOT NULL,
    -- друга проводка того самого напрямку для того самого переказу неможлива на рівні БД
    CONSTRAINT ux_ledger_transfer_account_direction UNIQUE (transfer_id, account_id, direction)
);

CREATE INDEX idx_ledger_account_booked ON ledger_entries (account_id, booked_at DESC);

-- Idempotent consumer: запис робиться в тій самій транзакції, що й зміна балансу
CREATE TABLE processed_messages (
    consumer     VARCHAR(100) NOT NULL,
    message_id   UUID         NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (consumer, message_id)
);
