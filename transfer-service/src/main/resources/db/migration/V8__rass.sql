-- v3: Risk-Adaptive Speculative Saga (RASS)
-- режим виконання конкретного переказу, оцінка ризику на момент рішення і причина рішення (журнал для аналізу)
ALTER TABLE transfers ADD COLUMN saga_mode VARCHAR(12) CHECK (saga_mode IN ('SPECULATIVE', 'CONSERVATIVE'));
ALTER TABLE transfers ADD COLUMN risk_estimate NUMERIC(6,5);
ALTER TABLE transfers ADD COLUMN risk_bucket VARCHAR(30);
ALTER TABLE transfers ADD COLUMN decision_reason VARCHAR(40);
ALTER TABLE transfers ADD COLUMN risk_observed BOOLEAN NOT NULL DEFAULT FALSE;

-- Апостеріорний розподіл Beta(alpha, beta) імовірності невдачі на кроці антифрод/кошти для кожного кошика ознак.
-- Оновлення з експоненційним забуванням: alpha <- alpha0 + gamma * (alpha - alpha0) + x, beta <- beta0 + gamma * (beta - beta0) + (1 - x)
CREATE TABLE saga_risk_stats (
    bucket       VARCHAR(30)      PRIMARY KEY,
    alpha        DOUBLE PRECISION NOT NULL,
    beta         DOUBLE PRECISION NOT NULL,
    observations BIGINT           NOT NULL,
    updated_at   TIMESTAMPTZ      NOT NULL
);

-- «Чи переказував цей ініціатор цьому отримувачу раніше» - ознака ризику, рахується локально
CREATE INDEX idx_transfers_initiator_destination ON transfers (initiator_id, destination_account_id) WHERE status = 'COMPLETED';
