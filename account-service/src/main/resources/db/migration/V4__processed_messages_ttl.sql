-- TTL-очищення processed_messages (ProcessedMessageCleanup) шукає старі записи за часом обробки
CREATE INDEX idx_processed_messages_processed_at ON processed_messages (processed_at);
