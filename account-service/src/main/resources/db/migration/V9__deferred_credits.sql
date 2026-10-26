-- Відкладені зарахування (app.credits.mode=DEFERRED): проводка CREDIT записується одразу (applied_at IS NULL, balance_after
-- ще невідомий), у баланс рахунку її згортає CreditFolder - тоді ж проставляються applied_at і balance_after.
-- Застосовані проводки (усі DEBIT, CREDIT режиму DIRECT, усі наявні) мають обидва поля; незастосованою може бути лише CREDIT.
ALTER TABLE ledger_entries ALTER COLUMN balance_after DROP NOT NULL;
ALTER TABLE ledger_entries ADD COLUMN applied_at TIMESTAMPTZ;
UPDATE ledger_entries SET applied_at = booked_at;
ALTER TABLE ledger_entries ADD CONSTRAINT ck_ledger_applied
    CHECK ((applied_at IS NULL) = (balance_after IS NULL) AND (applied_at IS NOT NULL OR direction = 'CREDIT'));
CREATE INDEX idx_ledger_unapplied ON ledger_entries (account_id) WHERE applied_at IS NULL;
