package ua.edu.transfer.transfers.outbox;

import java.time.Duration;

/**
 * У транзакції з'явилась подія outbox. Після коміту цієї транзакції (@TransactionalEventListener AFTER_COMMIT) publisher
 * прокидається одразу, а не чекає наступного опитування; із затримкою delay, якщо подію можна публікувати лише пізніше.
 */
public record OutboxEnqueued(Duration delay) {

    static final OutboxEnqueued INSTANCE = new OutboxEnqueued(Duration.ZERO);
}
