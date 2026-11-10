-- processed_messages.processed_at читає лише щогодинне TTL-очищення; рядки додаються в порядку часу, тож BRIN
-- (кілька сторінок на всю таблицю) замінює B-дерево, яке оновлювалося на кожне повідомлення.
DROP INDEX IF EXISTS idx_processed_messages_processed_at;
CREATE INDEX idx_processed_messages_processed_at ON processed_messages USING brin (processed_at) WITH (autosummarize = on);
