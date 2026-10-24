-- Ручне розв'язання переказів у ACTION_REQUIRED (оператор: COMPLETE / ROLLBACK)
-- command_round: номер «раунду» команд саги. Команди нового раунду мають нові commandId, інакше учасник
-- відкинув би їх як дублікати вже оброблених (commandId детермінований за переказом і командою).
ALTER TABLE transfers ADD COLUMN command_round INT NOT NULL DEFAULT 0;

-- Аудит: хто, коли, яку дію і чому застосував; з якою причиною переказ стояв в ACTION_REQUIRED
CREATE TABLE transfer_resolutions (
    id           BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    transfer_id  UUID         NOT NULL REFERENCES transfers (id),
    action       VARCHAR(20)  NOT NULL CHECK (action IN ('COMPLETE', 'ROLLBACK')),
    operator_id  UUID         NOT NULL,
    comment      VARCHAR(200) NOT NULL,
    from_reason  VARCHAR(100),
    created_at   TIMESTAMPTZ  NOT NULL
);

CREATE INDEX idx_transfer_resolutions_transfer ON transfer_resolutions (transfer_id, id);
