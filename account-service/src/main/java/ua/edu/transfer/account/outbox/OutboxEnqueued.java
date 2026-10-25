package ua.edu.transfer.account.outbox;

/**
 * У транзакції з'явилась подія outbox. Після коміту цієї транзакції (@TransactionalEventListener AFTER_COMMIT) publisher
 * прокидається одразу, а не чекає наступного опитування.
 */
public record OutboxEnqueued() {

    static final OutboxEnqueued INSTANCE = new OutboxEnqueued();
}
