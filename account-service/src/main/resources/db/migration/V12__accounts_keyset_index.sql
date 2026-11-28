-- Keyset-список рахунків (GET /api/v1/accounts/scroll): новіші спершу, id - розв'язання рівності; вартість сторінки не
-- залежить від її позиції. Індексовані стовпці ніколи не змінюються, тож HOT-оновлення балансу не страждають.
CREATE INDEX idx_accounts_created_id ON accounts (created_at DESC, id DESC);
