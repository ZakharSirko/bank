-- Три версії саги переказу для порівняння (v1 оркестрація, v2 хореографія, v3 паралельна сага)
ALTER TABLE transfers ADD COLUMN saga_version VARCHAR(20) NOT NULL DEFAULT 'ORCHESTRATION'
    CHECK (saga_version IN ('ORCHESTRATION', 'CHOREOGRAPHY', 'PARALLEL'));
-- момент першого переходу в кінцевий стан: тривалість саги end-to-end = completed_at - created_at
ALTER TABLE transfers ADD COLUMN completed_at TIMESTAMPTZ;
-- v3: результати двох паралельних кроків (антифрод і резерв), що об'єднуються перед розрахунком
ALTER TABLE transfers ADD COLUMN fraud_outcome VARCHAR(10) CHECK (fraud_outcome IN ('APPROVED', 'REVIEW', 'REJECTED'));
ALTER TABLE transfers ADD COLUMN funds_outcome VARCHAR(10) CHECK (funds_outcome IN ('RESERVED', 'FAILED'));

-- нові стани v3: SCREENING (антифрод і резерв паралельно), SETTLING (атомарний розрахунок)
ALTER TABLE transfers DROP CONSTRAINT transfers_status_check;
ALTER TABLE transfers ADD CONSTRAINT transfers_status_check CHECK (status IN (
    'FRAUD_CHECK', 'MANUAL_REVIEW', 'RESERVING', 'CREDITING', 'COMPLETING', 'COMPENSATING',
    'SCREENING', 'SETTLING', 'COMPLETED', 'REJECTED', 'FAILED', 'ACTION_REQUIRED'));

CREATE INDEX idx_transfers_version_created ON transfers (saga_version, created_at);
