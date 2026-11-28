-- Перевірки антифроду: результат по кожному переказу. З цієї ж таблиці рахується частота (ковзне вікно).
CREATE TABLE fraud_checks (
    transfer_id            UUID          PRIMARY KEY,
    command_id             UUID          NOT NULL UNIQUE,
    -- хто ініціював переказ (sub з JWT); для старих команд без ініціатора - рахунок-відправник
    initiator_key          UUID          NOT NULL,
    initiator_id           UUID,
    source_account_id      UUID          NOT NULL,
    destination_account_id UUID          NOT NULL,
    amount                 NUMERIC(19,4) NOT NULL CHECK (amount > 0),
    currency               VARCHAR(3)    NOT NULL CHECK (currency IN ('UAH', 'USD', 'EUR')),
    score                  INTEGER       NOT NULL CHECK (score >= 0),
    decision               VARCHAR(10)   NOT NULL CHECK (decision IN ('APPROVE', 'REVIEW', 'REJECT')),
    -- спрацьовані правила з вагами: "LARGE_AMOUNT:60,NEW_RECIPIENT:30"
    rules                  VARCHAR(500),
    checked_at             TIMESTAMPTZ   NOT NULL
);

-- частота: перевірки ініціатора за останні N хвилин
CREATE INDEX idx_fraud_checks_initiator_time ON fraud_checks (initiator_key, checked_at DESC);
-- черга оператора: перевірки з рішенням REVIEW/REJECT за часом
CREATE INDEX idx_fraud_checks_decision_time  ON fraud_checks (decision, checked_at DESC);

-- Отримувачі, яким ініціатор уже успішно переказував (з подій TransferCompleted у transfer.events)
CREATE TABLE known_recipients (
    initiator_key          UUID        NOT NULL,
    destination_account_id UUID        NOT NULL,
    first_completed_at     TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (initiator_key, destination_account_id)
);

-- Чорний список рахунків (керує ADMIN через API)
CREATE TABLE blocked_accounts (
    account_id UUID         PRIMARY KEY,
    reason     VARCHAR(200) NOT NULL,
    added_by   VARCHAR(100) NOT NULL,
    added_at   TIMESTAMPTZ  NOT NULL
);

-- Transactional Outbox: відповіді в fraud.events пишуться в тій самій транзакції, що й перевірка
CREATE TABLE outbox_events (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     UUID         NOT NULL UNIQUE,
    message_key  VARCHAR(64)  NOT NULL,
    event_type   VARCHAR(50)  NOT NULL,
    topic        VARCHAR(100) NOT NULL,
    payload      TEXT         NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL,
    published_at TIMESTAMPTZ
);

CREATE INDEX idx_outbox_unpublished ON outbox_events (id) WHERE published_at IS NULL;

-- Idempotent consumer: повторна доставка CheckFraud не створює другої перевірки й другої відповіді
CREATE TABLE processed_messages (
    consumer     VARCHAR(100) NOT NULL,
    message_id   UUID         NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL,
    PRIMARY KEY (consumer, message_id)
);
