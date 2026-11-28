-- Ініціатор переказу: id користувача (claim "sub" з JWT). Для переказів, створених до появи
-- автентифікації, лишається NULL.
ALTER TABLE transfers ADD COLUMN initiator_id UUID;

-- Idempotency-Key тепер унікальний у межах користувача, а не глобально: інакше клієнт, який випадково
-- (або навмисно) повторив чужий ключ, отримав би у відповідь чужий переказ.
-- NULLS NOT DISTINCT (PostgreSQL 15+): старі записи без ініціатора й далі не можуть повторювати ключ.
ALTER TABLE transfers DROP CONSTRAINT transfers_idempotency_key_key;
CREATE UNIQUE INDEX ux_transfers_initiator_idempotency_key
    ON transfers (initiator_id, idempotency_key) NULLS NOT DISTINCT;

-- "Мої перекази" для клієнта
CREATE INDEX idx_transfers_initiator_created ON transfers (initiator_id, created_at DESC);
