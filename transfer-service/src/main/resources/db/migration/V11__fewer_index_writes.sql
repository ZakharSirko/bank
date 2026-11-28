-- Менше записів в індекси на переказ. Кожен перехід змінює status і next_retry_at (обидва індексовані), тож оновлення
-- рядка transfers не HOT і додає запис у кожен індекс таблиці; індекс, якого не читає жоден запит, - чиста вартість.

-- (saga_version, created_at): жоден запит застосунку не фільтрує за версією саги.
DROP INDEX IF EXISTS idx_transfers_version_created;

-- Повний індекс за status: для частих статусів (COMPLETED, REJECTED) він не вибірковий, стани очікування покриває
-- частковий idx_transfers_in_flight. Лишаються черги оператора (рідкісні стани) - частковим індексом.
DROP INDEX IF EXISTS idx_transfers_status;
CREATE INDEX idx_transfers_attention ON transfers (status) WHERE status IN ('ACTION_REQUIRED', 'MANUAL_REVIEW', 'FAILED');

-- processed_messages.processed_at читає лише щогодинне TTL-очищення; рядки додаються в порядку часу, тож BRIN
-- (кілька сторінок на всю таблицю) замінює B-дерево, яке оновлювалося на кожну відповідь.
DROP INDEX IF EXISTS idx_processed_messages_processed_at;
CREATE INDEX idx_processed_messages_processed_at ON processed_messages USING brin (processed_at) WITH (autosummarize = on);
