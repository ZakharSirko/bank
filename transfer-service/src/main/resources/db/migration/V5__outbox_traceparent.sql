-- W3C traceparent span-а, у якому подію записано в outbox: publisher продовжує з ним trace (OutboxTracing)
ALTER TABLE outbox_events ADD COLUMN traceparent VARCHAR(55);
