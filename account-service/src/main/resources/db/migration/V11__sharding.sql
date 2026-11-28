-- Шардинг account-db (app.sharding.*) і асинхронне зарахування v3 (app.saga.settle-mode=ASYNC_CREDIT).
-- Таблиці є в кожній базі; без шардингу й у режимі ATOMIC вони порожні.

-- v1/v2, зарахування на іншому шарді: резерв відправника позначається "зарахування розпочато" до проводки на шарді
-- отримувача. Позначений резерв не можна звільнити, а списання дозволене (як після проводки CREDIT на тому самому шарді).
ALTER TABLE fund_reservations ADD COLUMN credit_claimed_at TIMESTAMPTZ;

-- v3 ASYNC_CREDIT, шард відправника: зарахування, відправлене отримувачу повідомленням (у тій самій транзакції, що й
-- списання). SENT - гроші в дорозі або вже зараховані; RETURNED - отримувач не прийняв (закритий, заблокований),
-- гроші повернуто відправнику.
CREATE TABLE outgoing_credits (
    transfer_id            UUID          PRIMARY KEY,
    source_account_id      UUID          NOT NULL REFERENCES accounts (id),
    destination_account_id UUID          NOT NULL,
    amount                 NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency               VARCHAR(3)    NOT NULL,
    status                 VARCHAR(10)   NOT NULL CHECK (status IN ('SENT', 'RETURNED')),
    created_at             TIMESTAMPTZ   NOT NULL,
    returned_at            TIMESTAMPTZ
);

-- v3 ASYNC_CREDIT, шард отримувача: прийняте зарахування (у тій самій транзакції, що й проводка CREDIT).
-- Інваріант кожного шарду: баланси + незгорнуті зарахування + outgoing(SENT) - incoming - поповнення = 0.
CREATE TABLE incoming_credits (
    transfer_id       UUID          PRIMARY KEY,
    account_id        UUID          NOT NULL REFERENCES accounts (id),
    source_account_id UUID          NOT NULL,
    amount            NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency          VARCHAR(3)    NOT NULL,
    received_at       TIMESTAMPTZ   NOT NULL
);

-- Довідник рахунків усіх шардів (репліка з account.events): перевірка отримувача на іншому шарді й реквізити
-- контрагента в історії без запиту до чужої бази. Оновлюється асинхронно (мілісекунди).
CREATE TABLE account_directory (
    id         UUID         PRIMARY KEY,
    owner_id   UUID         NOT NULL,
    iban       VARCHAR(34)  NOT NULL,
    name       VARCHAR(100) NOT NULL,
    currency   VARCHAR(3)   NOT NULL,
    status     VARCHAR(10)  NOT NULL,
    updated_at TIMESTAMPTZ  NOT NULL
);

-- Реєстр IBAN: глобальна унікальність при шардингу. Рядок IBAN живе на шарді hash(IBAN) і вставляється до рахунку.
CREATE TABLE iban_registry (
    iban       VARCHAR(34) PRIMARY KEY,
    account_id UUID        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);
