-- Штучна затримка рішення антифроду (fraud.extra-latency, експерименти): подія outbox стає доступною для публікації не раніше
-- not_before. NULL - одразу (типова поведінка).
ALTER TABLE outbox_events ADD COLUMN not_before TIMESTAMPTZ;
