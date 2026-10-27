package ua.edu.transfer.common.outbox;

import java.time.Duration;

/**
 * A transaction wrote an outbox message. After it commits, the publisher wakes up at once instead of waiting for the
 * next poll, or after {@code delay} when the message only becomes publishable later (not_before).
 */
public record OutboxEnqueued(Duration delay) {

    public static final OutboxEnqueued INSTANCE = new OutboxEnqueued(Duration.ZERO);
}
