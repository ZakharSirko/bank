-- Саги в дорозі (SagaBacklog рахує їх раз на 500 мс для допуску нових переказів і таймауту кроку):
-- частковий індекс лише за станами очікування, тож підрахунок не залежить від кількості завершених переказів.
CREATE INDEX idx_transfers_in_flight ON transfers (status)
    WHERE status IN ('FRAUD_CHECK', 'RESERVING', 'CREDITING', 'COMPLETING', 'COMPENSATING', 'SCREENING', 'SETTLING');
